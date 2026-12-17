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
	// new reader of a shadow topic that was dropped and joined again.
	log *geoLog
}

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

	// run ends at the start of Shutdown. It ends the searches, the checks and
	// the waits for messages, and no join, whose outcome would stay unknown.
	run  context.Context
	stop context.CancelFunc
	// work counts the joins and the shutdowns of gone shadows, which Shutdown waits for.
	work sync.WaitGroup

	mu       sync.Mutex
	changed  chan struct{}
	closing  bool
	closed   chan struct{}
	closeErr error
	names    topicNames
	// listed holds the shadow streams of the latest listing.
	listed map[string]bool
	logs   []*geoLog
	// turn is the index in logs of the log that gets the next turn.
	turn          int
	errors        []error
	lastYielded   *geoLog
	joining       map[string]bool
	refused       map[string]*refusedShadow
	removing      map[string]bool
	listingFailed bool
	// closeFailures are the failed shutdowns of logs once Shutdown started.
	closeFailures []*GeoReadError
}

// geoLog is one topic that the geo consumer reads, through its own consumer.
// The mutex of the geo consumer guards the fields below consumer.
type geoLog struct {
	owner    *IggyGeoConsumer
	origin   GeoOrigin
	consumer logConsumer
	// refill lets the wait for messages of the log go on.
	refill chan struct{}
	stop   context.CancelFunc

	// stream and topic are the names that the log was opened under. The local
	// stream follows a rename.
	stream string
	topic  string
	// parked marks that the log holds a message or an error, and waits for refill.
	parked  bool
	failure *GeoReadError
	// missing is the error of a shadow whose stream or topic was missing. The
	// log reads nothing until a check after the next search drops it or
	// reports the error.
	missing  *GeoReadError
	checking bool
}

type refusedShadow struct {
	attempts int
	retryAt  time.Time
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
	return startGeoConsumer(ctx, group, geo, catalog, cfg.logger)
}

func startGeoConsumer(ctx context.Context, name string, geo GeoOptions, catalog logCatalog, logger *slog.Logger) (*IggyGeoConsumer, error) {
	if geo.DiscoveryInterval == 0 {
		geo.DiscoveryInterval = DefaultDiscoveryInterval
	}
	if geo.Sources > GeoSourcesShadowsOnly || geo.DiscoveryInterval < 0 ||
		geo.DiscoveryInterval > math.MaxInt64>>maxRefusalBackoffShift {
		return nil, fmt.Errorf("%w: unknown sources, or a discovery interval that is negative or too long to schedule",
			ierror.ErrInvalidConfiguration)
	}
	run, stop := context.WithCancel(context.WithoutCancel(ctx))
	g := &IggyGeoConsumer{
		name: name, sources: geo.Sources, discovery: geo.DiscoveryInterval, catalog: catalog, logger: logger,
		run: run, stop: stop, changed: make(chan struct{}), closed: make(chan struct{}),
		joining: make(map[string]bool), refused: make(map[string]*refusedShadow), removing: make(map[string]bool),
	}
	if err := g.start(ctx); err != nil {
		stop()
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
	if g.lastYielded != nil {
		g.lastYielded.consumer.countUncounted()
		g.lastYielded = nil
	}
	for {
		if g.closing {
			g.mu.Unlock()
			return GeoReceivedMessage{}, ierror.ErrClientShutdown
		}
		if message, err, ok := g.takeLocked(); ok {
			g.mu.Unlock()
			return message, err
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return GeoReceivedMessage{}, ctx.Err()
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
				if ctx.Err() != nil {
					yield(message, err)
				}
				return
			}
			if !yield(message, err) {
				return
			}
		}
	}
}

// Commit stores the offset of a checkpoint in the topic that handed it over,
// see PartitionReader.Commit. It fails with ierror.ErrInvalidCommand for a
// checkpoint of another consumer and of a shadow topic that is gone.
func (g *IggyGeoConsumer) Commit(ctx context.Context, checkpoint GeoCheckpoint) error {
	if !g.reads(checkpoint.log) {
		return ierror.ErrInvalidCommand
	}
	return checkpoint.log.consumer.Commit(ctx, checkpoint.checkpoint)
}

// Mark counts a checkpoint in the topic that handed it over, see
// PartitionReader.Mark. It refuses the checkpoints that Commit refuses.
func (g *IggyGeoConsumer) Mark(checkpoint GeoCheckpoint) error {
	if !g.reads(checkpoint.log) {
		return ierror.ErrInvalidCommand
	}
	return checkpoint.log.consumer.Mark(checkpoint.checkpoint)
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
// whatever the others return, and Shutdown returns the first error, that of
// the topic in this cluster first. A later Shutdown returns the same result,
// or the error of its own ctx when that ends first.
func (g *IggyGeoConsumer) Shutdown(ctx context.Context) error {
	g.mu.Lock()
	if !g.closing {
		g.closing = true
		g.stop()
		logs := g.logs
		g.logs = nil
		g.lastYielded = nil
		g.broadcastLocked()
		for _, log := range logs {
			g.work.Add(1)
			go func() {
				defer g.work.Done()
				g.shutDown(context.WithoutCancel(ctx), log.origin, log.stream, log.consumer)
			}()
		}
		go func() {
			g.work.Wait()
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
		g.addLogLocked(GeoOrigin{}, found.names.stream, found.names.topic, consumer)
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
	g.listed = make(map[string]bool, len(shadows))
	for _, shadow := range shadows {
		g.listed[shadow.name] = true
	}
	for name := range g.refused {
		if !g.listed[name] {
			delete(g.refused, name)
		}
	}
	opened := make(map[string]bool)
	for _, log := range slices.Clone(g.logs) {
		switch {
		case log.origin.IsLocal():
		case !g.listed[log.stream]:
			g.dropLocked(log)
		default:
			opened[log.stream] = true
			// A reader that owns no partition never reads, so only a check finds
			// that its topic is gone while another topic keeps the shadow stream.
			if !log.checking {
				log.checking = true
				go g.check(log, log.missing)
			}
		}
	}
	now := time.Now()
	for _, shadow := range shadows {
		refused := g.refused[shadow.name]
		if opened[shadow.name] || g.joining[shadow.name] || g.removing[shadow.name] ||
			(refused != nil && now.Before(refused.retryAt)) {
			continue
		}
		g.joining[shadow.name] = true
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
	holds, err := g.catalog.holdsTopic(g.run, shadow.name, topic)
	if err == nil && holds && g.run.Err() == nil {
		consumer, err = g.catalog.openShadow(ctx, shadow.name, topic)
	}
	origin := GeoOrigin{name: shadow.origin}
	g.mu.Lock()
	delete(g.joining, shadow.name)
	switch {
	case g.closing && consumer != nil:
		g.mu.Unlock()
		g.shutDown(ctx, origin, shadow.name, consumer)
		return
	case g.closing:
	case consumer != nil && (!g.listed[shadow.name] || topic != g.names.topic):
		g.retireLocked(origin, shadow.name, consumer)
	case consumer != nil:
		delete(g.refused, shadow.name)
		g.addLogLocked(origin, shadow.name, topic, consumer)
	case err != nil && !missingLog(err):
		g.refuseLocked(shadow, err)
	}
	g.mu.Unlock()
}

// refuseLocked reports the first refusal of shadow, and tries the shadow again
// after a wait that grows with each refusal.
func (g *IggyGeoConsumer) refuseLocked(shadow shadowStream, err error) {
	refused := g.refused[shadow.name]
	if refused == nil {
		refused = &refusedShadow{}
		g.refused[shadow.name] = refused
		g.logger.Warn("A geo consumer cannot read a shadow stream", "consumer", g.name, "stream", shadow.name, "error", err)
		g.reportLocked(&GeoReadError{Origin: &GeoOrigin{name: shadow.origin}, Stream: shadow.name, Err: err})
	}
	refused.retryAt = time.Now().Add(g.discovery << min(refused.attempts, maxRefusalBackoffShift))
	refused.attempts++
}

// check drops log when its shadow stream no longer holds its topic. An error
// other than a missing one counts as holding it. reported is the error that
// made the log wait for this check, if there was one.
func (g *IggyGeoConsumer) check(log *geoLog, reported *GeoReadError) {
	holds, err := g.catalog.holdsTopic(g.run, log.stream, log.topic)
	if err != nil {
		holds = !missingLog(err)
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
		log.resumeLocked()
	}
}

func (g *IggyGeoConsumer) addLogLocked(origin GeoOrigin, stream, topic string, consumer logConsumer) {
	ctx, stop := context.WithCancel(g.run)
	log := &geoLog{
		owner: g, origin: origin, stream: stream, topic: topic, consumer: consumer,
		refill: make(chan struct{}, 1), stop: stop,
	}
	g.logs = append(g.logs, log)
	go g.hold(ctx, log)
}

// hold keeps one message of log ready for Next, and waits after it, or after
// an error, until Next needs more of the log.
func (g *IggyGeoConsumer) hold(ctx context.Context, log *geoLog) {
	for {
		err := log.consumer.hold(ctx)
		if ctx.Err() != nil {
			return
		}
		g.mu.Lock()
		log.parked = true
		if err != nil {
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
		select {
		case <-log.refill:
		case <-ctx.Done():
			return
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
		if log.missing != nil {
			continue
		}
		if failure := log.failure; failure != nil {
			g.turn = index + 1
			log.failure = nil
			log.resumeLocked()
			return GeoReceivedMessage{}, failure, true
		}
		received, ok := log.consumer.takeHeld()
		if !ok {
			log.resumeLocked()
			continue
		}
		g.turn = index + 1
		g.lastYielded = log
		return GeoReceivedMessage{
			Origin: log.origin, PartitionID: received.PartitionID, Message: received.Message,
			Checkpoint: GeoCheckpoint{checkpoint: received.Checkpoint, log: log}, EndsBatch: received.EndsBatch,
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
	if g.lastYielded == log {
		g.lastYielded = nil
	}
	log.stop()
	g.retireLocked(log.origin, log.stream, log.consumer)
}

// retireLocked shuts down the consumer of a shadow stream, which is not joined
// again before this consumer has left its group.
func (g *IggyGeoConsumer) retireLocked(origin GeoOrigin, stream string, consumer logConsumer) {
	g.logger.Info("A geo consumer stops reading a shadow stream", "consumer", g.name, "stream", stream)
	g.removing[stream] = true
	g.work.Add(1)
	go func() {
		defer g.work.Done()
		g.shutDown(context.WithoutCancel(g.run), origin, stream, consumer)
	}()
}

// shutDown shuts down consumer and reports its failure: to Next, or to
// Shutdown once that started.
func (g *IggyGeoConsumer) shutDown(ctx context.Context, origin GeoOrigin, stream string, consumer logConsumer) {
	err := consumer.Shutdown(ctx)
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.removing, stream)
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

func (g *IggyGeoConsumer) reads(log *geoLog) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return log != nil && log.owner == g && slices.Contains(g.logs, log)
}

func (g *IggyGeoConsumer) reportLocked(err error) {
	g.errors = append(g.errors, err)
	g.broadcastLocked()
}

func (g *IggyGeoConsumer) broadcastLocked() {
	close(g.changed)
	g.changed = make(chan struct{})
}

// resumeLocked lets a log that waits for Next read on.
func (l *geoLog) resumeLocked() {
	if l.parked {
		l.parked = false
		l.refill <- struct{}{}
	}
}
