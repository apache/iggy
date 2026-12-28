// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package reader

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
)

const (
	// DefaultDiscoveryInterval is how often a geo consumer lists the streams
	// for shadow topics unless its options say otherwise.
	DefaultDiscoveryInterval = 5 * time.Second
	// maxRefusalBackoffShift bounds the wait before a shadow that keeps
	// refusing is tried again to 2^4 discovery intervals.
	maxRefusalBackoffShift = 4
)

// GeoSources selects the topics of a geo topic that an IggyGeoConsumer reads.
type GeoSources uint8

const (
	// GeoSourcesBoth reads the topic in this cluster and each of its shadow topics.
	GeoSourcesBoth GeoSources = iota
	// GeoSourcesLocalOnly reads only the messages written in this datacenter.
	GeoSourcesLocalOnly
	// GeoSourcesShadowsOnly reads only the messages written in the other datacenters.
	GeoSourcesShadowsOnly
)

func (s GeoSources) readsLocal() bool   { return s != GeoSourcesShadowsOnly }
func (s GeoSources) readsShadows() bool { return s != GeoSourcesLocalOnly }

// GeoOrigin says where a message of an IggyGeoConsumer was written: the topic
// in this cluster, which the zero value names, or the shadow topic that serves
// the log of another datacenter. Two origins compare with ==.
type GeoOrigin struct {
	name string
}

// Name returns the shadow_origin of the shadow stream, or false for the topic
// in this cluster, because a client cannot read the origin of its cluster.
func (o GeoOrigin) Name() (string, bool) { return o.name, o.name != "" }

// IsLocal reports whether the origin is the topic in this cluster.
func (o GeoOrigin) IsLocal() bool { return o.name == "" }

// IsShadow reports whether the origin is a shadow topic.
func (o GeoOrigin) IsShadow() bool { return o.name != "" }

func (o GeoOrigin) String() string {
	if o.IsLocal() {
		return "local"
	}
	return o.name
}

// GeoCheckpoint is the position after one message of an IggyGeoConsumer, in
// the topic that handed it over.
type GeoCheckpoint struct {
	checkpoint iggcon.Checkpoint
	// log keeps the checkpoint off the topics of another consumer and off the
	// new reader of a shadow topic that was dropped and joined again. It does
	// not keep that reader alive.
	log *geoToken
}

// geoToken is the identity of one topic that a geo consumer reads. It is not
// empty, because pointers to empty values may be equal.
type geoToken struct{ _ byte }

// Checkpoint returns the position in the topic of the message.
func (c GeoCheckpoint) Checkpoint() iggcon.Checkpoint { return c.checkpoint }

// GeoReceivedMessage is one message that an IggyGeoConsumer handed over.
type GeoReceivedMessage struct {
	// Origin says where the message was written. Offsets and order hold within
	// one origin and partition.
	Origin      GeoOrigin
	PartitionID uint32
	Message     iggcon.IggyMessage
	// Checkpoint is the position after the message, for a commit or a mark.
	Checkpoint GeoCheckpoint
	// EndsBatch marks the last message of the batch that the reader read.
	EndsBatch bool
}

// GeoReadError is an error of one topic of an IggyGeoConsumer, or of its
// search for shadow topics. The consumer stays usable after it. For an error
// of a read it wraps a *ReadError.
type GeoReadError struct {
	// Origin is the origin of the topic, nil for an error of the consumer
	// itself, such as a listing of the streams that failed.
	Origin *GeoOrigin
	// Stream is the stream of the topic, empty when Origin is nil.
	Stream string
	Err    error
}

func (e *GeoReadError) Error() string {
	if e.Origin == nil {
		return fmt.Sprintf("geo consumer: %v", e.Err)
	}
	return fmt.Sprintf("stream %s of origin %s: %v", e.Stream, e.Origin, e.Err)
}

func (e *GeoReadError) Unwrap() error { return e.Err }

// GeoOptions are the options that only a geo consumer has. The zero value
// reads the topic in this cluster and its shadow topics.
type GeoOptions struct {
	Sources GeoSources
	// DiscoveryInterval is how often the consumer looks for shadow topics that
	// appeared or went away, DefaultDiscoveryInterval when zero.
	DiscoveryInterval time.Duration
}

// IggyGeoConsumer reads a geo topic and its shadow topics as one consumer,
// through one consumer group name.
//
// A geo topic exists in each datacenter under the same stream and topic name.
// The messages written in another datacenter are in a read-only shadow topic
// of the same name. Each topic is a separate log, with its own group of that
// name, offsets and partition assignment, and commits as the commit policy of
// the reader options says. Order holds within one origin and partition only.
//
// The consumer takes turns between the topics that have messages. Every
// discovery interval it lists the streams that the user may read, starts to
// read each new shadow topic and stops reading each one that is gone. A shadow
// topic that it cannot open is reported once and tried again later. A message
// counts in its topic only once Next returns it. One caller at a time calls
// Next. Call Shutdown when done.
type IggyGeoConsumer struct {
	name      string
	sources   GeoSources
	discovery time.Duration
	catalog   logCatalog
	logger    *slog.Logger
	// onRead marks that a read stores the offset of its batch, so the topics
	// read only while a Next waits.
	onRead bool

	// run ends at the start of Shutdown. It ends the searches, the checks and
	// the waits for messages, and no join, whose outcome would stay unknown.
	run  context.Context
	stop context.CancelFunc
	// shutdownCtx is shared by every child shutDown call and cancels when the
	// first Shutdown context ends.
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
	// work counts the joins and the shutdowns of gone shadows, which Shutdown waits for.
	work sync.WaitGroup

	mu       sync.Mutex
	changed  chan struct{}
	closing  bool
	closed   chan struct{}
	closeErr error
	names    topicNames
	// listed holds the shadow streams of the latest listing. The maps of shadow
	// streams have their ids as keys, because a peer can rename a stream.
	listed map[uint32]shadowStream
	logs   []*geoLog
	// turn is the index in logs of the log that gets the next turn.
	turn   int
	errors []error
	// lastYielded is the log of the message that the application works on. When
	// it is dropped, its shutdown waits for the next Next or Shutdown, because
	// the shutdown counts that message.
	lastYielded   *geoLog
	joining       map[uint32]bool
	refused       map[uint32]*refusedShadow
	removing      map[uint32]bool
	listingFailed bool
	// closeFailures are the failed shutdowns of logs once Shutdown started.
	closeFailures []*GeoReadError
}

// geoLog is one topic that the geo consumer reads, through its own consumer.
// The mutex of the geo consumer guards the fields below consumer.
type geoLog struct {
	token    *geoToken
	origin   GeoOrigin
	consumer logConsumer
	// shadow is the topic that a shadow was opened with.
	shadow shadowTopic
	// refill lets the wait for messages of the log go on, until its context ends.
	refill chan context.Context
	run    context.Context
	stop   context.CancelFunc

	// stream and topic are the names that the log was opened under. The stream
	// of the local log follows a rename.
	stream   string
	streamID uint32
	topic    string
	// pause ends a wait for messages under CommitOnRead.
	pause   context.CancelFunc
	dropped bool
	// parked marks that the log waits for refill, with a message, an error or
	// nothing.
	parked bool
	// held is set while the consumer may hold a message, so a turn locks no
	// consumer that holds none.
	held    bool
	failure *GeoReadError
	// missing is the error of a shadow whose stream or topic was missing. The
	// log reads nothing until a check after the next search drops it or
	// reports the error.
	missing  *GeoReadError
	checking bool
}

// refusedShadow is the retry state of a shadow stream id. Another origin can
// take a freed id, so the state holds only for the stream that it names.
type refusedShadow struct {
	name     string
	origin   string
	attempts int
	retryAt  time.Time
}

// resetFor starts the retries again when shadow is another stream than the
// refused one, so its first refusal is reported and it is joined at once.
func (r *refusedShadow) resetFor(shadow shadowStream) {
	if r.name != shadow.name || r.origin != shadow.origin {
		*r = refusedShadow{name: shadow.name, origin: shadow.origin}
	}
}

// NewIggyGeoConsumer starts a consumer of the geo topic topicId of streamId in
// this cluster and of its shadow topics. consumer is a group named by its
// name, and options apply to the reader of each topic, see NewPartitionReader.
//
// The group must exist on the topic in this cluster. The consumer creates it
// on a shadow topic that has none. NewIggyGeoConsumer waits for the first
// listing of the streams, and for no join of a shadow topic. It fails with
// ierror.ErrInvalidConfiguration for a topic that is not a geo topic and for a
// shadow stream when it reads the topic in this cluster, for a standalone
// consumer, and for a group named by its id.
func NewIggyGeoConsumer(
	ctx context.Context,
	client iggcon.Client,
	streamId, topicId iggcon.Identifier,
	consumer iggcon.Consumer,
	geo GeoOptions,
	options ...Option,
) (*IggyGeoConsumer, error) {
	client, _, err := transportOf(client)
	if err != nil {
		return nil, err
	}
	if consumer.Kind != iggcon.ConsumerKindGroup {
		return nil, fmt.Errorf("%w: only a consumer group reads a geo topic with its shadows", ierror.ErrInvalidConfiguration)
	}
	group, err := consumer.Id.String()
	if err != nil {
		return nil, fmt.Errorf("%w: a geo consumer joins a group of the same name on each topic, so its group needs a name",
			ierror.ErrInvalidConfiguration)
	}
	cfg, err := newConfig(consumer, options)
	if err != nil {
		return nil, err
	}
	catalog := &clientCatalog{
		client: client, stream: streamId, topic: topicId, consumer: consumer, group: group,
		options: slices.Clone(options), logger: cfg.logger,
	}
	return startGeoConsumer(ctx, group, geo, catalog, cfg.options.Commit.Kind == iggcon.CommitOnRead, cfg.logger)
}

func startGeoConsumer(
	ctx context.Context, name string, geo GeoOptions, catalog logCatalog, onRead bool, logger *slog.Logger,
) (*IggyGeoConsumer, error) {
	if geo.DiscoveryInterval == 0 {
		geo.DiscoveryInterval = DefaultDiscoveryInterval
	}
	if geo.Sources > GeoSourcesShadowsOnly || geo.DiscoveryInterval < 0 ||
		geo.DiscoveryInterval > math.MaxInt64>>maxRefusalBackoffShift {
		return nil, fmt.Errorf("%w: unknown sources, or a discovery interval that is negative or too long to schedule",
			ierror.ErrInvalidConfiguration)
	}
	run, stop := context.WithCancel(context.WithoutCancel(ctx))
	shutdownCtx, shutdownCancel := context.WithCancel(context.WithoutCancel(ctx))
	g := &IggyGeoConsumer{
		name: name, sources: geo.Sources, discovery: geo.DiscoveryInterval, catalog: catalog, logger: logger, onRead: onRead,
		run: run, stop: stop, shutdownCtx: shutdownCtx, shutdownCancel: shutdownCancel,
		changed: make(chan struct{}), closed: make(chan struct{}),
		joining: make(map[uint32]bool), refused: make(map[uint32]*refusedShadow), removing: make(map[uint32]bool),
	}
	if err := g.start(ctx); err != nil {
		stop()
		shutdownCancel()
		return nil, err
	}
	return g, nil
}

// Name returns the name of the consumer group on each topic.
func (g *IggyGeoConsumer) Name() string { return g.name }

// Origins returns the origins of the topics that the consumer reads now, the
// topic in this cluster first when it reads it.
func (g *IggyGeoConsumer) Origins() []GeoOrigin {
	g.mu.Lock()
	defer g.mu.Unlock()
	origins := make([]GeoOrigin, 0, len(g.logs))
	for _, log := range g.logs {
		origins = append(origins, log.origin)
	}
	return origins
}

// Next returns the next message of any topic. It fails with a *GeoReadError
// for an error of one topic or of the search for shadow topics, after which
// the consumer goes on, and with ierror.ErrClientShutdown after Shutdown. A
// cancelled call loses no message.
func (g *IggyGeoConsumer) Next(ctx context.Context) (GeoReceivedMessage, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if last := g.lastYielded; last != nil {
		g.lastYielded = nil
		last.consumer.countUncounted()
		if last.dropped {
			g.retireLocked(last.origin, last.stream, last.streamID, last.consumer)
		}
	}
	defer g.pauseLocked()
	for {
		if g.closing {
			return GeoReceivedMessage{}, ierror.ErrClientShutdown
		}
		if err := ctx.Err(); err != nil {
			return GeoReceivedMessage{}, err
		}
		if message, err, ok := g.takeLocked(); ok {
			return message, err
		}
		g.demandLocked()
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
		}
		g.mu.Lock()
	}
}

// Messages yields the messages until ctx ends or Shutdown. Unlike the one of
// an IggyConsumer it goes on after it yields an error of one topic.
func (g *IggyGeoConsumer) Messages(ctx context.Context) iter.Seq2[GeoReceivedMessage, error] {
	return func(yield func(GeoReceivedMessage, error) bool) {
		for {
			message, err := g.Next(ctx)
			var readError *GeoReadError
			if err != nil && !errors.As(err, &readError) {
				if errors.Is(err, ierror.ErrClientShutdown) && g.isClosing() {
					return
				}
				yield(message, err)
				return
			}
			if !yield(message, err) {
				return
			}
		}
	}
}

func (g *IggyGeoConsumer) isClosing() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closing
}

// Commit stores the offset of a checkpoint in the topic that handed it over,
// see PartitionReader.Commit. It fails with ierror.ErrInvalidCommand for a
// checkpoint of another consumer and of a shadow topic that is gone.
func (g *IggyGeoConsumer) Commit(ctx context.Context, checkpoint GeoCheckpoint) error {
	consumer := g.consumerOf(checkpoint.log)
	if consumer == nil {
		return ierror.ErrInvalidCommand
	}
	return consumer.Commit(ctx, checkpoint.checkpoint)
}

// Mark counts a checkpoint in the topic that handed it over, see
// PartitionReader.Mark. It refuses the checkpoints that Commit refuses.
func (g *IggyGeoConsumer) Mark(checkpoint GeoCheckpoint) error {
	consumer := g.consumerOf(checkpoint.log)
	if consumer == nil {
		return ierror.ErrInvalidCommand
	}
	return consumer.Mark(checkpoint.checkpoint)
}

// Seek sets the next position of a partition in the topic of origin, see
// PartitionReader.Seek. Take origin from the GeoReadError that stopped the
// partition. It fails with ierror.ErrInvalidCommand when the consumer reads no
// topic of origin, and with ierror.ErrClientShutdown after Shutdown.
func (g *IggyGeoConsumer) Seek(ctx context.Context, origin GeoOrigin, partitionID uint32, start iggcon.PollingStrategy) error {
	g.mu.Lock()
	closing := g.closing
	index := slices.IndexFunc(g.logs, func(log *geoLog) bool { return log.origin == origin })
	var log *geoLog
	if index >= 0 {
		log = g.logs[index]
	}
	g.mu.Unlock()
	if closing {
		return ierror.ErrClientShutdown
	}
	if log == nil {
		return fmt.Errorf("%w: the consumer reads no topic of origin %s", ierror.ErrInvalidCommand, origin)
	}
	return log.consumer.Seek(ctx, partitionID, start)
}

// Shutdown shuts down the consumer of each topic, see IggyConsumer.Shutdown,
// also of the shadow topics that still join or leave. Each topic shuts down
// whatever the others return, and ctx bounds their owner-lookup retries.
// Shutdown returns the first error (that of the topic in this cluster first)
// once all leaves finish, or ctx.Err() at the deadline while the leaves finish
// in the background. A later Shutdown returns the same result, or the error of
// its own ctx when that ends first.
func (g *IggyGeoConsumer) Shutdown(ctx context.Context) error {
	g.mu.Lock()
	first := !g.closing
	if first {
		g.closing = true
		stopShutdown := context.AfterFunc(ctx, g.shutdownCancel)
		g.stop()
		logs := g.logs
		if last := g.lastYielded; last != nil && last.dropped {
			logs = append(logs, last)
		}
		g.logs = nil
		g.lastYielded = nil
		g.broadcastLocked()
		for _, log := range logs {
			g.work.Add(1)
			go func() {
				defer g.work.Done()
				g.shutDown(g.shutdownCtx, log.origin, log.stream, log.streamID, log.consumer, log.dropped)
			}()
		}
		go func() {
			g.work.Wait()
			stopShutdown()
			g.shutdownCancel()
			g.mu.Lock()
			for _, failure := range g.closeFailures {
				if g.closeErr == nil || failure.Origin.IsLocal() {
					g.closeErr = failure
				}
			}
			g.mu.Unlock()
			close(g.closed)
		}()
	}
	g.mu.Unlock()
	select {
	case <-g.closed:
		return g.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// start checks and opens the topic in this cluster, then waits for the first
// listing of the streams.
func (g *IggyGeoConsumer) start(ctx context.Context) error {
	if g.sources.readsLocal() {
		found, err := g.catalog.findLocal(ctx)
		if err != nil {
			return err
		}
		if found.shadowOrigin != "" {
			return fmt.Errorf("%w: stream %s is a shadow stream", ierror.ErrInvalidConfiguration, found.names.stream)
		}
		if !found.geo {
			return fmt.Errorf("%w: topic %s is not a geo topic", ierror.ErrInvalidConfiguration, found.names.topic)
		}
		consumer, err := g.catalog.openLocal(ctx)
		if err != nil {
			return err
		}
		g.mu.Lock()
		g.names = found.names
		g.addLogLocked(&geoLog{stream: found.names.stream, topic: found.names.topic, consumer: consumer})
		g.mu.Unlock()
	} else {
		names, err := g.catalog.findNames(ctx)
		if err != nil {
			return err
		}
		g.names = names
	}
	if !g.sources.readsShadows() {
		return nil
	}
	g.search(ctx)
	go g.discover()
	if err := ctx.Err(); err != nil {
		_ = g.Shutdown(context.WithoutCancel(ctx))
		return err
	}
	return nil
}

func (g *IggyGeoConsumer) discover() {
	ticker := time.NewTicker(g.discovery)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			g.search(g.run)
		case <-g.run.Done():
			return
		}
	}
}

// search lists the streams and applies what it found.
func (g *IggyGeoConsumer) search(ctx context.Context) {
	names, err := g.catalog.findNames(ctx)
	var shadows []shadowStream
	if err == nil {
		shadows, err = g.catalog.shadowStreams(ctx)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closing || ctx.Err() != nil {
		return
	}
	if err != nil {
		if !g.listingFailed {
			g.logger.Warn("A geo consumer cannot list the streams to find the shadow topics", "consumer", g.name, "error", err)
			g.reportLocked(&GeoReadError{Err: err})
		}
		g.listingFailed = true
		return
	}
	g.listingFailed = false
	g.renameLocked(names)
	shadows = slices.DeleteFunc(shadows, func(shadow shadowStream) bool {
		return shadow.name != shadowStreamPrefix+shadow.origin+"_"+names.stream
	})
	g.listed = make(map[uint32]shadowStream, len(shadows))
	for _, shadow := range shadows {
		g.listed[shadow.id] = shadow
	}
	for id, refused := range g.refused {
		if shadow, listed := g.listed[id]; listed {
			refused.resetFor(shadow)
		} else {
			delete(g.refused, id)
		}
	}
	opened := make(map[uint32]bool)
	for _, log := range slices.Clone(g.logs) {
		if log.origin.IsLocal() {
			continue
		}
		shadow := g.listed[log.streamID]
		// The rejoin check of the reader knows the stream by the name that it
		// opened, so a renamed stream needs a new reader.
		if shadow.origin != log.origin.name || shadow.name != log.stream {
			g.dropLocked(log)
			continue
		}
		opened[log.streamID] = true
		// A reader that owns no partition never reads, so only a check finds
		// that its topic is gone while another topic keeps the shadow stream.
		if !log.checking {
			log.checking = true
			go g.check(log, shadow, log.missing)
		}
	}
	now := time.Now()
	for _, shadow := range shadows {
		refused := g.refused[shadow.id]
		if opened[shadow.id] || g.joining[shadow.id] || g.removing[shadow.id] ||
			(refused != nil && now.Before(refused.retryAt)) {
			continue
		}
		g.joining[shadow.id] = true
		g.work.Add(1)
		go g.join(shadow, names.topic)
	}
}

// renameLocked keeps the names that a search found. They change when the
// caller named the stream or the topic by its id. A shadow stream can hold the
// topic under both names, so each reader of the old name stops, and a later
// search opens the new one.
func (g *IggyGeoConsumer) renameLocked(names topicNames) {
	if names == g.names {
		return
	}
	g.names = names
	for _, log := range slices.Clone(g.logs) {
		if log.origin.IsLocal() {
			log.stream = names.stream
		} else if log.topic != names.topic {
			g.dropLocked(log)
		}
	}
}

// join opens the consumer of the topic in shadow when the stream holds it.
func (g *IggyGeoConsumer) join(shadow shadowStream, topic string) {
	defer g.work.Done()
	// An end of the join in the middle would leave a member that nobody owns.
	ctx := context.WithoutCancel(g.run)
	var consumer logConsumer
	found, holds, err := g.catalog.findTopic(g.run, shadow, topic)
	if err == nil && holds && g.run.Err() == nil {
		consumer, err = g.catalog.openShadow(ctx, shadow, topic, found)
	}
	// Another stream or topic can have taken the id before the consumer joined.
	replaced := false
	if consumer != nil {
		var joined shadowTopic
		joined, holds, err = g.catalog.findTopic(g.run, shadow, topic)
		replaced = err != nil || !holds || joined != found
	}
	origin := GeoOrigin{name: shadow.origin}
	g.mu.Lock()
	delete(g.joining, shadow.id)
	// A search during the join can have found the stream or the topic renamed, or
	// another stream under the id.
	obsolete := g.listed[shadow.id] != shadow || topic != g.names.topic
	switch {
	case g.closing && consumer != nil:
		g.mu.Unlock()
		g.shutDown(g.shutdownCtx, origin, shadow.name, shadow.id, consumer, replaced)
		return
	case g.closing:
	case consumer != nil && (replaced || obsolete):
		g.retireLocked(origin, shadow.name, shadow.id, consumer)
		if err != nil && !obsolete && !missingLog(err) {
			g.refuseLocked(shadow, err)
		}
	case consumer != nil:
		delete(g.refused, shadow.id)
		g.addLogLocked(&geoLog{
			origin: origin, stream: shadow.name, streamID: shadow.id, topic: topic, shadow: found, consumer: consumer,
		})
	case err != nil && !obsolete && !missingLog(err):
		g.refuseLocked(shadow, err)
	}
	g.mu.Unlock()
}

// refuseLocked reports the first refusal of shadow, and tries the shadow again
// after a wait that grows with each refusal.
func (g *IggyGeoConsumer) refuseLocked(shadow shadowStream, err error) {
	refused := g.refused[shadow.id]
	if refused == nil {
		refused = &refusedShadow{}
		g.refused[shadow.id] = refused
	}
	refused.resetFor(shadow)
	if refused.attempts == 0 {
		g.logger.Warn("A geo consumer cannot read a shadow stream", "consumer", g.name, "stream", shadow.name, "error", err)
		g.reportLocked(&GeoReadError{Origin: &GeoOrigin{name: shadow.origin}, Stream: shadow.name, Err: err})
	}
	refused.retryAt = time.Now().Add(g.discovery << min(refused.attempts, maxRefusalBackoffShift))
	refused.attempts++
}

// check drops log when its shadow stream no longer holds its topic, or holds
// another one under its name, which has no group of this consumer. An error
// other than a missing one counts as holding it. reported is the error that
// made the log wait for this check, if there was one.
func (g *IggyGeoConsumer) check(log *geoLog, shadow shadowStream, reported *GeoReadError) {
	found, holds, err := g.catalog.findTopic(g.run, shadow, log.topic)
	if err != nil {
		holds = !missingLog(err)
	} else {
		holds = holds && found == log.shadow
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	log.checking = false
	if g.closing || !slices.Contains(g.logs, log) {
		return
	}
	if !holds {
		g.dropLocked(log)
	} else if reported != nil {
		log.missing = nil
		g.reportLocked(reported)
		g.resumeLocked(log)
	}
}

func (g *IggyGeoConsumer) addLogLocked(log *geoLog) {
	log.token = new(geoToken)
	log.run, log.stop = context.WithCancel(g.run)
	log.refill = make(chan context.Context, 1)
	log.parked = true
	g.logs = append(g.logs, log)
	go g.hold(log)
	g.resumeLocked(log)
	// A Next that waits demands messages of a new topic too.
	g.broadcastLocked()
}

// hold keeps one message of log ready for Next. Before each wait for messages,
// and after a message or an error, it waits until Next needs more of the log.
func (g *IggyGeoConsumer) hold(log *geoLog) {
	for {
		var ctx context.Context
		select {
		case ctx = <-log.refill:
		case <-log.run.Done():
			return
		}
		err := log.consumer.hold(ctx)
		if log.run.Err() != nil {
			return
		}
		g.mu.Lock()
		log.parked = true
		log.held = err == nil
		if err != nil && (ctx.Err() == nil || !errors.Is(err, ctx.Err())) {
			origin := log.origin
			failure := &GeoReadError{Origin: &origin, Stream: log.stream, Err: err}
			// A node that did not apply a new shadow yet answers not found too, so
			// a check after the next search decides whether the shadow is gone.
			if log.origin.IsShadow() && missingLog(err) {
				log.missing = failure
			} else {
				log.failure = failure
			}
		}
		g.broadcastLocked()
		g.mu.Unlock()
	}
}

// resumeLocked lets a log that waits for Next read on. Under CommitOnRead it
// stays parked until a Next waits.
func (g *IggyGeoConsumer) resumeLocked(log *geoLog) {
	if log.parked && !g.onRead {
		log.parked = false
		log.refill <- log.run
	}
}

// demandLocked lets every log read until pauseLocked, under CommitOnRead. No
// log holds a message or an error when a Next starts to wait.
func (g *IggyGeoConsumer) demandLocked() {
	if !g.onRead {
		return
	}
	for _, log := range g.logs {
		if log.parked && log.missing == nil {
			if log.pause != nil {
				log.pause()
			}
			log.parked = false
			var demand context.Context
			demand, log.pause = context.WithCancel(log.run)
			log.refill <- demand
		}
	}
}

// pauseLocked ends the waits that demandLocked started. Without it a read could
// store offsets after the Next that asked for messages returned. The reader
// stops reading for a cancelled wait at once, before the wait itself ends.
func (g *IggyGeoConsumer) pauseLocked() {
	if !g.onRead {
		return
	}
	for _, log := range g.logs {
		if log.pause != nil {
			log.pause()
			log.pause = nil
		}
	}
}

// takeLocked returns the first error of the consumer, or the next message or
// error of the logs in turn, and false when every log came back empty.
func (g *IggyGeoConsumer) takeLocked() (GeoReceivedMessage, error, bool) {
	if len(g.errors) > 0 {
		err := g.errors[0]
		g.errors = g.errors[1:]
		return GeoReceivedMessage{}, err, true
	}
	count := len(g.logs)
	for step := range count {
		index := (g.turn + step) % count
		log := g.logs[index]
		if !log.parked || log.missing != nil {
			continue
		}
		if failure := log.failure; failure != nil {
			g.turn = index + 1
			log.failure = nil
			g.resumeLocked(log)
			return GeoReceivedMessage{}, failure, true
		}
		if !log.held {
			g.resumeLocked(log)
			continue
		}
		received, ok := log.consumer.takeHeld()
		if !ok {
			log.held = false
			g.resumeLocked(log)
			continue
		}
		g.turn = index + 1
		g.lastYielded = log
		return GeoReceivedMessage{
			Origin: log.origin, PartitionID: received.PartitionID, Message: received.Message,
			Checkpoint: GeoCheckpoint{checkpoint: received.Checkpoint, log: log.token}, EndsBatch: received.EndsBatch,
		}, nil, true
	}
	return GeoReceivedMessage{}, nil, false
}

// dropLocked stops reading a shadow whose stream or topic is gone or renamed.
func (g *IggyGeoConsumer) dropLocked(log *geoLog) {
	index := slices.Index(g.logs, log)
	if index < 0 {
		return
	}
	g.logs = slices.Delete(g.logs, index, index+1)
	if index < g.turn {
		g.turn--
	}
	log.dropped = true
	log.stop()
	if g.lastYielded == log {
		g.removing[log.streamID] = true
		return
	}
	g.retireLocked(log.origin, log.stream, log.streamID, log.consumer)
}

// retireLocked shuts down the consumer of a shadow stream, which is not joined
// again before this consumer has left its group.
func (g *IggyGeoConsumer) retireLocked(origin GeoOrigin, stream string, streamID uint32, consumer logConsumer) {
	g.logger.Info("A geo consumer stops reading a shadow stream", "consumer", g.name, "stream", stream)
	g.removing[streamID] = true
	g.work.Add(1)
	go func() {
		defer g.work.Done()
		g.shutDown(g.shutdownCtx, origin, stream, streamID, consumer, true)
	}()
}

// shutDown shuts down consumer and reports its failure: to Next, or to
// Shutdown once that started. The group of a gone topic went with it, so the
// refused leave of a retired consumer is no failure.
func (g *IggyGeoConsumer) shutDown(
	ctx context.Context, origin GeoOrigin, stream string, streamID uint32, consumer logConsumer, retired bool,
) {
	err := consumer.Shutdown(ctx)
	var gone *missingGroupTopicError
	if retired && errors.As(err, &gone) {
		err = nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.removing, streamID)
	if err == nil {
		return
	}
	failure := &GeoReadError{Origin: &origin, Stream: stream, Err: err}
	g.logger.Warn("A geo consumer failed to shut down the consumer of a topic", "consumer", g.name, "stream", stream, "error", err)
	if g.closing {
		g.closeFailures = append(g.closeFailures, failure)
	} else {
		g.reportLocked(failure)
	}
}

// consumerOf returns the consumer of the topic that token names, or nil when
// the consumer reads no such topic. A dropped topic still takes the checkpoint
// of the message that the application works on.
func (g *IggyGeoConsumer) consumerOf(token *geoToken) logConsumer {
	g.mu.Lock()
	defer g.mu.Unlock()
	if token == nil {
		return nil
	}
	if last := g.lastYielded; last != nil && last.token == token {
		return last.consumer
	}
	for _, log := range g.logs {
		if log.token == token {
			return log.consumer
		}
	}
	return nil
}

func (g *IggyGeoConsumer) reportLocked(err error) {
	g.errors = append(g.errors, err)
	g.broadcastLocked()
}

func (g *IggyGeoConsumer) broadcastLocked() {
	close(g.changed)
	g.changed = make(chan struct{})
}
