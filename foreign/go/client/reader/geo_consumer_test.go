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
	"log/slog"
	"sync"
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testDiscovery = 10 * time.Millisecond

var errTest = errors.New("test failure")

// fakeLog is the consumer of one topic. A message of it has only a partition.
type fakeLog struct {
	mu    sync.Mutex
	items []any
	// held marks that hold found a message, and only then takeHeld returns one.
	held      bool
	arrived   chan struct{}
	handed    int
	counted   int
	commits   int
	marks     int
	seeks     []uint32
	shutdowns int
	// shutdownErr is the result of Shutdown, which waits for shutdownRelease when set.
	shutdownErr     error
	shutdownRelease chan struct{}
	shutdownCtx     context.Context
	holdCtxs        []context.Context
	holdStarted     chan struct{}
	dropNextTake    bool
}

func newFakeLog(partitions ...uint32) *fakeLog {
	log := &fakeLog{arrived: make(chan struct{}, 1)}
	for _, partition := range partitions {
		log.push(partition)
	}
	return log
}

// push adds a message of a partition, or an error.
func (l *fakeLog) push(item any) {
	l.mu.Lock()
	l.items = append(l.items, item)
	l.mu.Unlock()
	select {
	case l.arrived <- struct{}{}:
	default:
	}
}

func (l *fakeLog) hold(ctx context.Context) error {
	l.mu.Lock()
	l.holdCtxs = append(l.holdCtxs, ctx)
	started := l.holdStarted
	l.mu.Unlock()
	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	for {
		l.mu.Lock()
		if len(l.items) > 0 {
			err, failed := l.items[0].(error)
			if failed {
				l.items = l.items[1:]
			}
			l.held = !failed
			l.mu.Unlock()
			return err
		}
		l.mu.Unlock()
		select {
		case <-l.arrived:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (l *fakeLog) takeHeld() (ReceivedMessage, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.dropNextTake {
		l.dropNextTake = false
		l.items, l.held = nil, false
		return ReceivedMessage{}, false
	}
	if len(l.items) == 0 || !l.held {
		return ReceivedMessage{}, false
	}
	partition, ok := l.items[0].(uint32)
	if !ok {
		l.held = false
		return ReceivedMessage{}, false
	}
	l.items = l.items[1:]
	l.handed++
	return ReceivedMessage{PartitionID: partition}, true
}

func (l *fakeLog) countUncounted() { l.mu.Lock(); defer l.mu.Unlock(); l.counted = l.handed }

func (l *fakeLog) Commit(context.Context, iggcon.Checkpoint) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.commits++
	return nil
}

func (l *fakeLog) Mark(iggcon.Checkpoint) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.marks++
	return nil
}

// Seek drops the messages of the log, as a seek of its only partition does.
func (l *fakeLog) Seek(_ context.Context, partitionID uint32, _ iggcon.PollingStrategy) error {
	l.mu.Lock()
	l.items, l.held = nil, false
	l.seeks = append(l.seeks, partitionID)
	l.mu.Unlock()
	return nil
}

func (l *fakeLog) Shutdown(ctx context.Context) error {
	l.mu.Lock()
	l.shutdownCtx = ctx
	l.mu.Unlock()
	if l.shutdownRelease != nil {
		<-l.shutdownRelease
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.shutdowns++
	return l.shutdownErr
}

func (l *fakeLog) counts() (handed, counted, commits, shutdowns int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.handed, l.counted, l.commits, l.shutdowns
}

// fakeCatalog serves the topic payments of the stream orders and its shadows.
type fakeCatalog struct {
	mu      sync.Mutex
	local   localTopic
	log     *fakeLog
	shadows map[string]*fakeLog
	// topicGone names the shadow origins whose stream holds no topic.
	topicGone map[string]bool
	streamIDs map[string]uint32
	createdAt map[string]uint64
	openErr   map[string]error
	opened    map[string]int
	listErr   error
	// onOpen runs once, with the catalog locked, when the next shadow opens.
	onOpen   func()
	listings int
	// openRelease, when set, holds each shadow that opens until it closes.
	openRelease chan struct{}
}

func newFakeCatalog(local *fakeLog, shadows map[string]*fakeLog) *fakeCatalog {
	return &fakeCatalog{
		local: localTopic{names: topicNames{stream: "orders", topic: "payments"}, geo: true},
		log:   local, shadows: shadows,
		streamIDs: make(map[string]uint32), createdAt: make(map[string]uint64),
		topicGone: make(map[string]bool), openErr: make(map[string]error), opened: make(map[string]int),
	}
}

func (c *fakeCatalog) change(change func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	change()
}

func (c *fakeCatalog) findLocal(context.Context) (localTopic, error)  { return c.local, nil }
func (c *fakeCatalog) openLocal(context.Context) (logConsumer, error) { return c.log, nil }
func (c *fakeCatalog) findNames(context.Context) (topicNames, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.local.names, nil
}

func (c *fakeCatalog) shadowStreams(context.Context) ([]shadowStream, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listings++
	if c.listErr != nil {
		return nil, c.listErr
	}
	shadows := []shadowStream{{id: 99, name: "__shadow_dc-z_invoices", origin: "dc-z"}}
	for origin := range c.shadows {
		shadows = append(shadows, shadowStream{id: c.streamIDs[origin], name: shadowStreamPrefix + origin + "_" + c.local.names.stream, origin: origin})
	}
	return shadows, nil
}

func (c *fakeCatalog) findTopic(_ context.Context, shadow shadowStream, _ string) (shadowTopic, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for origin := range c.shadows {
		if c.streamIDs[origin] == shadow.id && origin == shadow.origin {
			return shadowTopic{createdAt: c.createdAt[origin]}, !c.topicGone[origin], nil
		}
	}
	return shadowTopic{}, false, nil
}

func (c *fakeCatalog) openShadow(_ context.Context, shadow shadowStream, _ string, _ shadowTopic) (logConsumer, error) {
	log, err := c.open(shadow)
	if c.openRelease != nil {
		<-c.openRelease
	}
	return log, err
}

func (c *fakeCatalog) open(shadow shadowStream) (logConsumer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for origin, log := range c.shadows {
		if c.streamIDs[origin] == shadow.id {
			c.opened[origin]++
			if err := c.openErr[origin]; err != nil {
				return nil, err
			}
			if c.onOpen != nil {
				c.onOpen()
				c.onOpen = nil
			}
			return log, nil
		}
	}
	return nil, ierror.ErrStreamNameNotFound
}

func shadowOf(origin string) string { return shadowStreamPrefix + origin + "_orders" }

func startGeo(t *testing.T, catalog *fakeCatalog, sources GeoSources) *IggyGeoConsumer {
	t.Helper()
	consumer, err := startGeoConsumer(context.Background(), "billing",
		GeoOptions{Sources: sources, DiscoveryInterval: testDiscovery}, catalog, false, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Shutdown(context.Background()) })
	return consumer
}

func nextGeo(t *testing.T, consumer *IggyGeoConsumer) (GeoReceivedMessage, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	message, err := consumer.Next(ctx)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	return message, err
}

func awaitOrigins(t *testing.T, consumer *IggyGeoConsumer, origins ...string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var found []string
		for _, origin := range consumer.Origins() {
			found = append(found, origin.String())
		}
		return assert.ObjectsAreEqual(origins, found)
	}, testTimeout, time.Millisecond)
}

func TestIggyGeoConsumer_TakesTurnsBetweenTheTopicInThisClusterAndItsShadows(t *testing.T) {
	local, shadow := newFakeLog(0, 0, 0), newFakeLog(1, 1, 1)
	consumer := startGeo(t, newFakeCatalog(local, map[string]*fakeLog{"dc-b": shadow}), GeoSourcesBoth)
	awaitOrigins(t, consumer, "local", "dc-b")
	require.Eventually(t, func() bool {
		consumer.mu.Lock()
		defer consumer.mu.Unlock()
		return consumer.logs[0].parked && consumer.logs[1].parked
	}, testTimeout, time.Millisecond)

	var origins []string
	for range 6 {
		message, err := nextGeo(t, consumer)
		require.NoError(t, err)
		assert.Equal(t, message.Origin.IsShadow(), message.PartitionID == 1)
		origins = append(origins, message.Origin.String())
	}

	assert.Equal(t, []string{"local", "dc-b", "local", "dc-b", "local", "dc-b"}, origins)
}

func TestIggyGeoConsumer_ReadsOnlyTheSourcesItWasGiven(t *testing.T) {
	for _, test := range []struct {
		sources GeoSources
		origins []string
	}{{GeoSourcesLocalOnly, []string{"local"}}, {GeoSourcesShadowsOnly, []string{"dc-b"}}} {
		consumer := startGeo(t, newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": newFakeLog()}), test.sources)
		awaitOrigins(t, consumer, test.origins...)
		time.Sleep(3 * testDiscovery)
		awaitOrigins(t, consumer, test.origins...)
	}
}

func TestIggyGeoConsumer_RefusesAnOrdinaryTopicAndAShadowStream(t *testing.T) {
	for _, change := range []func(*localTopic){
		func(local *localTopic) { local.geo = false },
		func(local *localTopic) { local.shadowOrigin = "dc-b" },
	} {
		catalog := newFakeCatalog(newFakeLog(), nil)
		change(&catalog.local)
		_, err := startGeoConsumer(context.Background(), "billing", GeoOptions{}, catalog, false, slog.New(slog.DiscardHandler))
		require.ErrorIs(t, err, ierror.ErrInvalidConfiguration)
	}
}

func TestNewIggyGeoConsumer_RefusesAConsumerWithoutAGroupNameAndABadInterval(t *testing.T) {
	client := newFakeClient()
	name, err := iggcon.NewIdentifier("billing")
	require.NoError(t, err)
	for _, test := range []struct {
		consumer iggcon.Consumer
		geo      GeoOptions
	}{
		{iggcon.NewSingleConsumer(name), GeoOptions{}},
		{iggcon.NewGroupConsumer(identifier(t, 1)), GeoOptions{}},
		{iggcon.NewGroupConsumer(name), GeoOptions{DiscoveryInterval: -1}},
		{iggcon.NewGroupConsumer(name), GeoOptions{Sources: GeoSourcesShadowsOnly + 1}},
	} {
		_, err := NewIggyGeoConsumer(context.Background(), client, identifier(t, 1), identifier(t, 2), test.consumer, test.geo)
		require.ErrorIs(t, err, ierror.ErrInvalidConfiguration)
	}
}

func TestIggyGeoConsumer_FollowsShadowsThatAppearAndGoAway(t *testing.T) {
	local, appeared := newFakeLog(), newFakeLog(1)
	catalog := newFakeCatalog(local, map[string]*fakeLog{})
	consumer := startGeo(t, catalog, GeoSourcesBoth)
	awaitOrigins(t, consumer, "local")

	catalog.change(func() { catalog.shadows["dc-b"] = appeared })
	message, err := nextGeo(t, consumer)
	require.NoError(t, err)
	origin, shadow := message.Origin.Name()
	assert.Equal(t, "dc-b", origin)
	assert.True(t, shadow)

	catalog.change(func() { delete(catalog.shadows, "dc-b") })
	awaitOrigins(t, consumer, "local")
	require.NoError(t, consumer.Commit(context.Background(), message.Checkpoint), "the application still works on the message")
	_, _, _, shutdowns := appeared.counts()
	assert.Zero(t, shutdowns, "the shutdown would count the message")
	local.push(uint32(0))
	_, err = nextGeo(t, consumer)
	require.NoError(t, err)
	require.Eventually(t, func() bool { _, _, _, shutdowns := appeared.counts(); return shutdowns == 1 }, testTimeout, time.Millisecond)
	assert.ErrorIs(t, consumer.Commit(context.Background(), message.Checkpoint), ierror.ErrInvalidCommand)
}

func TestIggyGeoConsumer_JoinsAReturnedShadowOnlyAfterItsOldConsumerLeft(t *testing.T) {
	old := newFakeLog()
	old.shutdownRelease = make(chan struct{})
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": old})
	consumer := startGeo(t, catalog, GeoSourcesBoth)
	awaitOrigins(t, consumer, "local", "dc-b")
	catalog.change(func() { delete(catalog.shadows, "dc-b") })
	awaitOrigins(t, consumer, "local")

	catalog.change(func() { catalog.shadows["dc-b"] = newFakeLog() })
	time.Sleep(3 * testDiscovery)
	catalog.change(func() { assert.Equal(t, 1, catalog.opened["dc-b"]) })
	close(old.shutdownRelease)

	awaitOrigins(t, consumer, "local", "dc-b")
}

func TestIggyGeoConsumer_NamesTheTopicOfAReadErrorAndReadsOn(t *testing.T) {
	shadow := newFakeLog()
	consumer := startGeo(t, newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": shadow}), GeoSourcesBoth)
	partition := uint32(3)
	shadow.push(error(&ReadError{PartitionID: &partition, Err: errTest}))
	shadow.push(uint32(3))

	_, err := nextGeo(t, consumer)
	var geoError *GeoReadError
	require.ErrorAs(t, err, &geoError)
	require.NotNil(t, geoError.Origin)
	assert.Equal(t, "dc-b", geoError.Origin.String())
	assert.Equal(t, shadowOf("dc-b"), geoError.Stream)
	var readError *ReadError
	require.ErrorAs(t, err, &readError)
	assert.Equal(t, partition, *readError.PartitionID)

	message, err := nextGeo(t, consumer)
	require.NoError(t, err)
	assert.Equal(t, partition, message.PartitionID)
}

func TestIggyGeoConsumer_ReportsAShadowThatItCannotOpenOnceAndTriesItAgain(t *testing.T) {
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": newFakeLog(1)})
	catalog.openErr["dc-b"] = errTest
	consumer := startGeo(t, catalog, GeoSourcesBoth)

	_, err := nextGeo(t, consumer)
	require.ErrorIs(t, err, errTest)
	require.Eventually(t, func() bool {
		catalog.mu.Lock()
		defer catalog.mu.Unlock()
		return catalog.opened["dc-b"] >= 3
	}, testTimeout, time.Millisecond)
	catalog.change(func() { delete(catalog.openErr, "dc-b") })

	_, err = nextGeo(t, consumer)
	require.NoError(t, err, "later refusals are not reported again")
}

func TestIggyGeoConsumer_ReportsTheRefusalOfAnotherOriginThatTookARefusedStreamID(t *testing.T) {
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": newFakeLog(1)})
	catalog.openErr["dc-b"] = errTest
	consumer := startGeo(t, catalog, GeoSourcesBoth)
	_, err := nextGeo(t, consumer)
	require.ErrorIs(t, err, errTest)
	require.Eventually(t, func() bool {
		catalog.mu.Lock()
		defer catalog.mu.Unlock()
		return catalog.opened["dc-b"] >= 3
	}, testTimeout, time.Millisecond)

	catalog.change(func() {
		catalog.shadows = map[string]*fakeLog{"dc-c": newFakeLog(2)}
		catalog.openErr = map[string]error{"dc-c": errTest}
	})
	_, err = nextGeo(t, consumer)

	var geoError *GeoReadError
	require.ErrorAs(t, err, &geoError)
	assert.Equal(t, &GeoOrigin{name: "dc-c"}, geoError.Origin)
	assert.Equal(t, shadowOf("dc-c"), geoError.Stream)
}

func TestIggyGeoConsumer_ReportsAFailedListingOnceAndFindsTheShadowsLater(t *testing.T) {
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": newFakeLog(1)})
	catalog.listErr = errTest
	consumer := startGeo(t, catalog, GeoSourcesBoth)

	_, err := nextGeo(t, consumer)
	var geoError *GeoReadError
	require.ErrorAs(t, err, &geoError)
	assert.Nil(t, geoError.Origin)
	require.ErrorIs(t, err, errTest)
	time.Sleep(3 * testDiscovery)
	catalog.change(func() { catalog.listErr = nil })

	_, err = nextGeo(t, consumer)
	require.NoError(t, err)
}

func TestIggyGeoConsumer_DropsAShadowWhoseTopicIsGoneWithoutAnError(t *testing.T) {
	shadow := newFakeLog()
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": shadow})
	consumer := startGeo(t, catalog, GeoSourcesBoth)
	awaitOrigins(t, consumer, "local", "dc-b")

	catalog.change(func() { catalog.topicGone["dc-b"] = true })
	shadow.push(error(ierror.ErrTopicNameNotFound))
	awaitOrigins(t, consumer, "local")

	ctx, cancel := context.WithTimeout(context.Background(), 3*testDiscovery)
	defer cancel()
	_, err := consumer.Next(ctx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestIggyGeoConsumer_ReportsAMissingErrorOfAShadowThatStillHoldsItsTopic(t *testing.T) {
	shadow := newFakeLog()
	consumer := startGeo(t, newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": shadow}), GeoSourcesBoth)
	shadow.push(error(ierror.ErrTopicNameNotFound))
	shadow.push(uint32(1))

	_, err := nextGeo(t, consumer)
	require.ErrorIs(t, err, ierror.ErrTopicNameNotFound)
	message, err := nextGeo(t, consumer)
	require.NoError(t, err)
	assert.True(t, message.Origin.IsShadow())
}

func TestIggyGeoConsumer_FollowsARenameOfTheTopic(t *testing.T) {
	old := newFakeLog()
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": old})
	consumer := startGeo(t, catalog, GeoSourcesBoth)
	awaitOrigins(t, consumer, "local", "dc-b")

	renamed := newFakeLog(1)
	catalog.change(func() {
		catalog.local.names.topic = "invoices"
		catalog.shadows["dc-b"] = renamed
	})

	_, err := nextGeo(t, consumer)
	require.NoError(t, err)
	_, _, _, shutdowns := old.counts()
	assert.Equal(t, 1, shutdowns)
}

func TestIggyGeoConsumer_OpensAShadowStreamThatBothClustersRenamedAgain(t *testing.T) {
	old := newFakeLog()
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": old})
	consumer := startGeo(t, catalog, GeoSourcesBoth)
	awaitOrigins(t, consumer, "local", "dc-b")

	left := 0
	catalog.change(func() {
		catalog.local.names.stream = "invoices"
		catalog.shadows["dc-b"] = newFakeLog(1)
		catalog.onOpen = func() { _, _, _, left = old.counts() }
	})

	_, err := nextGeo(t, consumer)
	require.NoError(t, err)
	assert.Equal(t, 1, left, "the old reader left its group before the new one joined")
}

func TestIggyGeoConsumer_DropsAJoinThatEndsAfterBothClustersRenamedTheStream(t *testing.T) {
	for name, refusal := range map[string]error{"opened": nil, "refused": ierror.ErrUnauthorized} {
		t.Run(name, func(t *testing.T) {
			old := newFakeLog(1)
			catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": old})
			catalog.openRelease = make(chan struct{})
			if refusal != nil {
				catalog.openErr["dc-b"] = refusal
			}
			consumer := startGeo(t, catalog, GeoSourcesBoth)
			opens := func(count int) func() bool {
				return func() bool {
					catalog.mu.Lock()
					defer catalog.mu.Unlock()
					return catalog.opened["dc-b"] == count
				}
			}
			require.Eventually(t, opens(1), testTimeout, time.Millisecond)
			var listings int
			catalog.change(func() {
				catalog.local.names.stream = "invoices"
				catalog.shadows["dc-b"] = newFakeLog(2)
				delete(catalog.openErr, "dc-b")
				listings = catalog.listings
			})
			require.Eventually(t, func() bool {
				catalog.mu.Lock()
				defer catalog.mu.Unlock()
				return catalog.listings >= listings+2
			}, testTimeout, time.Millisecond, "a search applied the new name")
			close(catalog.openRelease)

			message, err := nextGeo(t, consumer)
			require.NoError(t, err, "nothing reports the refusal of the old name")
			assert.Equal(t, uint32(2), message.PartitionID, "the old stream hands nothing over")
		})
	}
}

func TestIggyGeoConsumer_CommitsAndMarksInTheTopicThatHandedTheMessageOver(t *testing.T) {
	local, shadow := newFakeLog(), newFakeLog(1)
	consumer := startGeo(t, newFakeCatalog(local, map[string]*fakeLog{"dc-b": shadow}), GeoSourcesBoth)
	other := startGeo(t, newFakeCatalog(newFakeLog(), nil), GeoSourcesBoth)
	message, err := nextGeo(t, consumer)
	require.NoError(t, err)

	require.NoError(t, consumer.Commit(context.Background(), message.Checkpoint))
	require.NoError(t, consumer.Mark(message.Checkpoint))

	assert.Equal(t, []int{0, 0, 1, 1}, []int{local.commits, local.marks, shadow.commits, shadow.marks})
	assert.ErrorIs(t, other.Commit(context.Background(), message.Checkpoint), ierror.ErrInvalidCommand)
	assert.ErrorIs(t, consumer.Mark(GeoCheckpoint{}), ierror.ErrInvalidCommand)
}

func TestIggyGeoConsumer_CountsAMessageOnlyOnceTheNextOneIsAskedFor(t *testing.T) {
	local, shadow := newFakeLog(0, 0), newFakeLog()
	consumer := startGeo(t, newFakeCatalog(local, map[string]*fakeLog{"dc-b": shadow}), GeoSourcesBoth)
	_, err := nextGeo(t, consumer)
	require.NoError(t, err)
	handed, counted, _, _ := local.counts()
	assert.Equal(t, []int{1, 0}, []int{handed, counted}, "the message that the log holds is not handed over")

	_, err = nextGeo(t, consumer)
	require.NoError(t, err)

	_, counted, _, _ = local.counts()
	assert.Equal(t, 1, counted)
}

func TestIggyGeoConsumer_ReadsOnAfterASeekDropsTheMessagesThatATopicHolds(t *testing.T) {
	shadow := newFakeLog(1, 1)
	consumer := startGeo(t, newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": shadow}), GeoSourcesBoth)
	message, err := nextGeo(t, consumer)
	require.NoError(t, err)

	require.NoError(t, consumer.Seek(context.Background(), message.Origin, 1, iggcon.OffsetPollingStrategy(0)))
	next := make(chan error, 1)
	go func() { _, err := consumer.Next(context.Background()); next <- err }()
	time.Sleep(testDiscovery)
	shadow.push(uint32(1))

	select {
	case err := <-next:
		require.NoError(t, err)
	case <-time.After(testTimeout):
		t.Fatal("the topic did not read on after the seek")
	}
	assert.Equal(t, []uint32{1}, shadow.seeks)
	assert.ErrorIs(t, consumer.Seek(context.Background(), GeoOrigin{name: "dc-x"}, 1, iggcon.NextPollingStrategy()),
		ierror.ErrInvalidCommand)
}

func TestIggyGeoConsumer_ShutdownEndsNextAndReturnsTheErrorOfTheTopicInThisClusterFirst(t *testing.T) {
	local, shadow := newFakeLog(), newFakeLog()
	localErr := errors.New("local failure")
	local.shutdownErr, shadow.shutdownErr = localErr, errTest
	consumer := startGeo(t, newFakeCatalog(local, map[string]*fakeLog{"dc-b": shadow}), GeoSourcesBoth)
	awaitOrigins(t, consumer, "local", "dc-b")
	next := make(chan error, 1)
	go func() { _, err := consumer.Next(context.Background()); next <- err }()
	time.Sleep(testDiscovery)

	err := consumer.Shutdown(context.Background())

	require.ErrorIs(t, err, localErr)
	require.ErrorIs(t, <-next, ierror.ErrClientShutdown)
	require.ErrorIs(t, consumer.Shutdown(context.Background()), localErr)
	for _, log := range []*fakeLog{local, shadow} {
		_, _, _, shutdowns := log.counts()
		assert.Equal(t, 1, shutdowns)
	}
}

func TestIggyGeoConsumer_ShutdownReturnsDeadlineWhileLeavesFinish(t *testing.T) {
	local, shadow := newFakeLog(), newFakeLog()
	local.shutdownRelease, shadow.shutdownRelease = make(chan struct{}), make(chan struct{})
	consumer := startGeo(t, newFakeCatalog(local, map[string]*fakeLog{"dc-b": shadow}), GeoSourcesBoth)
	var releaseOnce sync.Once
	releaseAll := func() {
		releaseOnce.Do(func() {
			close(local.shutdownRelease)
			close(shadow.shutdownRelease)
		})
	}
	t.Cleanup(releaseAll)
	awaitOrigins(t, consumer, "local", "dc-b")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- consumer.Shutdown(ctx) }()

	require.Eventually(t, func() bool {
		local.mu.Lock()
		lctx := local.shutdownCtx
		local.mu.Unlock()
		shadow.mu.Lock()
		sctx := shadow.shutdownCtx
		shadow.mu.Unlock()
		return lctx != nil && sctx != nil && lctx.Err() != nil && sctx.Err() != nil
	}, 500*time.Millisecond, 5*time.Millisecond, "child shutdown contexts must cancel when Shutdown deadline ends")

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded, "first Shutdown must return ctx.Err() at the deadline while leaves finish")
	case <-time.After(testTimeout):
		releaseAll()
		t.Fatal("Shutdown did not return at its deadline")
	}

	releaseAll()
	require.NoError(t, consumer.Shutdown(context.Background()), "a later Shutdown must wait for leaves and return their result")
	for _, log := range []*fakeLog{local, shadow} {
		_, _, _, shutdowns := log.counts()
		assert.Equal(t, 1, shutdowns)
	}
}

func TestIggyGeoConsumer_MessagesGoesOnAfterAnErrorOfATopicAndEndsAtShutdown(t *testing.T) {
	local := newFakeLog()
	local.push(error(errTest))
	local.push(uint32(0))
	consumer := startGeo(t, newFakeCatalog(local, nil), GeoSourcesLocalOnly)
	var failures, messages int

	for _, err := range consumer.Messages(context.Background()) {
		if err != nil {
			failures++
			continue
		}
		messages++
		require.NoError(t, consumer.Shutdown(context.Background()))
	}

	assert.Equal(t, []int{1, 1}, []int{failures, messages})

	t.Run("cancelled context", func(t *testing.T) {
		local := newFakeLog()
		local.holdStarted = make(chan struct{}, 1)
		c := startGeo(t, newFakeCatalog(local, nil), GeoSourcesLocalOnly)
		ctx, cancel := context.WithCancel(context.Background())
		var got error
		done := make(chan struct{})
		go func() {
			defer close(done)
			for _, err := range c.Messages(ctx) {
				got = err
			}
		}()
		select {
		case <-local.holdStarted:
		case <-time.After(testTimeout):
			cancel()
			t.Fatal("the local reader did not start")
		}
		cancel()
		<-done
		assert.ErrorIs(t, got, context.Canceled)
	})

	t.Run("shutdown with cancelled context", func(t *testing.T) {
		c := startGeo(t, newFakeCatalog(newFakeLog(), nil), GeoSourcesLocalOnly)
		ctx, cancel := context.WithCancel(context.Background())
		require.NoError(t, c.Shutdown(context.Background()))
		cancel()
		var got error
		for _, err := range c.Messages(ctx) {
			got = err
		}
		assert.NoError(t, got, "Messages must not yield ErrClientShutdown when consumer already shut down")
	})
}

func TestIggyGeoConsumer_ShutdownShutsDownADroppedTopicWhoseMessageWasTheLast(t *testing.T) {
	shadow := newFakeLog(1)
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": shadow})
	consumer := startGeo(t, catalog, GeoSourcesBoth)
	_, err := nextGeo(t, consumer)
	require.NoError(t, err)
	catalog.change(func() { delete(catalog.shadows, "dc-b") })
	awaitOrigins(t, consumer, "local")

	require.NoError(t, consumer.Shutdown(context.Background()))

	_, _, _, shutdowns := shadow.counts()
	assert.Equal(t, 1, shutdowns)
}

func TestIggyGeoConsumer_ReopensATopicThatReturnedUnderTheSameName(t *testing.T) {
	old := newFakeLog()
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": old})
	consumer := startGeo(t, catalog, GeoSourcesBoth)
	awaitOrigins(t, consumer, "local", "dc-b")

	catalog.change(func() {
		catalog.createdAt["dc-b"] = 1
		catalog.shadows["dc-b"] = newFakeLog(1)
	})

	message, err := nextGeo(t, consumer)
	require.NoError(t, err)
	assert.Equal(t, "dc-b", message.Origin.String())
	_, _, _, shutdowns := old.counts()
	assert.Equal(t, 1, shutdowns)
}

func TestIggyGeoConsumer_ReadsOnDemandOnlyWhenAReadStoresOffsets(t *testing.T) {
	local, shadow := newFakeLog(), newFakeLog(1)
	consumer, err := startGeoConsumer(context.Background(), "billing", GeoOptions{DiscoveryInterval: testDiscovery},
		newFakeCatalog(local, map[string]*fakeLog{"dc-b": shadow}), true, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Shutdown(context.Background()) })
	awaitOrigins(t, consumer, "local", "dc-b")
	time.Sleep(3 * testDiscovery)
	holds := func(log *fakeLog) bool { log.mu.Lock(); defer log.mu.Unlock(); return log.held }
	assert.False(t, holds(shadow), "nothing reads before the first Next")

	message, err := nextGeo(t, consumer)
	require.NoError(t, err)
	assert.Equal(t, "dc-b", message.Origin.String())
	require.Eventually(t, func() bool {
		consumer.mu.Lock()
		defer consumer.mu.Unlock()
		return consumer.logs[0].parked
	}, testTimeout, time.Millisecond, "the wait of the other topic ends with Next")
	local.push(uint32(0))
	time.Sleep(3 * testDiscovery)
	assert.False(t, holds(local), "nothing reads between two calls of Next")

	message, err = nextGeo(t, consumer)
	require.NoError(t, err)
	assert.True(t, message.Origin.IsLocal())
}

func TestIggyGeoConsumer_CancelsEarlierDemandContextAfterSeekUnderOnRead(t *testing.T) {
	local := newFakeLog(0)
	local.holdStarted = make(chan struct{}, 4)
	local.dropNextTake = true
	consumer, err := startGeoConsumer(context.Background(), "billing", GeoOptions{DiscoveryInterval: testDiscovery},
		newFakeCatalog(local, nil), true, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Shutdown(context.Background()) })

	nextDone := make(chan error, 1)
	go func() { _, err := consumer.Next(context.Background()); nextDone <- err }()

	// First demand finds item 0, Seek drops it before takeHeld, triggering a second demandLocked.
	select {
	case <-local.holdStarted:
	case <-time.After(testTimeout):
		t.Fatal("first demand did not start")
	}
	select {
	case <-local.holdStarted:
	case <-time.After(testTimeout):
		t.Fatal("second demand did not start")
	}
	local.push(uint32(1))
	select {
	case err := <-nextDone:
		require.NoError(t, err)
	case <-time.After(testTimeout):
		t.Fatal("Next did not return")
	}

	local.mu.Lock()
	ctxs := append([]context.Context(nil), local.holdCtxs...)
	local.mu.Unlock()
	require.Len(t, ctxs, 2)
	assert.ErrorIs(t, ctxs[0].Err(), context.Canceled, "first demand context must be cancelled before overwriting log.pause")
	assert.ErrorIs(t, ctxs[1].Err(), context.Canceled, "second demand context must be cancelled when Next returns")
}

func TestIggyGeoConsumer_ACancelledNextLeavesAHeldMessage(t *testing.T) {
	local := newFakeLog(0)
	consumer := startGeo(t, newFakeCatalog(local, nil), GeoSourcesLocalOnly)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := consumer.Next(ctx)
	require.ErrorIs(t, err, context.Canceled)

	_, err = nextGeo(t, consumer)
	require.NoError(t, err)
}

// The consumer of the old shadow already joined the stream that took its id.
func TestIggyGeoConsumer_LeavesAShadowWhoseStreamIDWentToAnotherOrigin(t *testing.T) {
	old, reused := newFakeLog(uint32(1)), newFakeLog(uint32(2))
	catalog := newFakeCatalog(newFakeLog(), map[string]*fakeLog{"dc-b": old})
	catalog.onOpen = func() {
		delete(catalog.shadows, "dc-b")
		catalog.shadows["dc-c"] = reused
	}
	consumer := startGeo(t, catalog, GeoSourcesBoth)

	message, err := nextGeo(t, consumer)

	require.NoError(t, err)
	assert.Equal(t, GeoOrigin{name: "dc-c"}, message.Origin)
	handed, _, _, shutdowns := old.counts()
	assert.Equal(t, []int{0, 1}, []int{handed, shutdowns})
}

func TestIggyGeoConsumer_IgnoresOnlyTheRefusedLeaveOfAGoneTopic(t *testing.T) {
	for name, test := range map[string]struct {
		shutdownErr error
		reported    bool
	}{
		"leave": {&missingGroupTopicError{ierror.ErrTopicIdNotFound}, false},
		"store": {ierror.ErrTopicIdNotFound, true},
	} {
		t.Run(name, func(t *testing.T) {
			local, shadow := newFakeLog(), newFakeLog()
			shadow.shutdownErr = test.shutdownErr
			catalog := newFakeCatalog(local, map[string]*fakeLog{"dc-b": shadow})
			consumer := startGeo(t, catalog, GeoSourcesBoth)
			require.Eventually(t, func() bool { return len(consumer.Origins()) == 2 }, testTimeout, time.Millisecond)
			catalog.change(func() { delete(catalog.shadows, "dc-b") })
			require.Eventually(t, func() bool {
				_, _, _, shutdowns := shadow.counts()
				return shutdowns == 1
			}, testTimeout, time.Millisecond)
			time.Sleep(testDiscovery)
			local.push(uint32(0))

			_, err := nextGeo(t, consumer)

			assert.Equal(t, test.reported, errors.Is(err, ierror.ErrTopicIdNotFound), "%v", err)
		})
	}
}

func TestPartitionReader_NamesALeaveOfAGoneTopic(t *testing.T) {
	client := newFakeClient()
	client.leaveErr = ierror.ErrTopicIdNotFound
	reader := member(t, client, waitOneSecond, 1)

	err := reader.Close(context.Background())

	var gone *missingGroupTopicError
	require.ErrorAs(t, err, &gone)
	assert.ErrorIs(t, err, ierror.ErrTopicIdNotFound)
}

func TestClientCatalog_FailsForAMissingStream(t *testing.T) {
	catalog := &clientCatalog{client: nilStreamClient{}, stream: identifier(t, 1), topic: identifier(t, 2)}
	_, err := catalog.findNames(context.Background())
	require.ErrorIs(t, err, ierror.ErrStreamIdNotFound)
	_, err = catalog.findLocal(context.Background())
	require.ErrorIs(t, err, ierror.ErrStreamIdNotFound)
}

// nilStreamClient answers a missing stream as the TCP client does.
type nilStreamClient struct{ iggcon.Client }

func (nilStreamClient) GetStream(context.Context, iggcon.Identifier) (*iggcon.StreamDetails, error) {
	return nil, nil
}

func TestClientCatalog_FailsForAMissingTopic(t *testing.T) {
	client := &nilTopicClient{stream: iggcon.Stream{Id: 1, Name: "orders"}}
	catalog := &clientCatalog{client: client, stream: identifier(t, 1), topic: identifier(t, 2)}
	_, err := catalog.findNames(context.Background())
	require.ErrorIs(t, err, ierror.ErrTopicIdNotFound)
	_, err = catalog.findLocal(context.Background())
	require.ErrorIs(t, err, ierror.ErrTopicIdNotFound)
}

func TestClientCatalog_FindsNoMissingShadowTopic(t *testing.T) {
	origin := iggcon.HeaderValue{Kind: iggcon.String, Value: []byte("dc-b")}
	shadow := shadowStream{id: 7, name: "__shadow_dc-b_orders", origin: "dc-b"}
	client := &nilTopicClient{stream: iggcon.Stream{
		Id:             shadow.id,
		Name:           shadow.name,
		TopicsCount:    1,
		DerivedOptions: map[string]iggcon.HeaderValue{string(iggcon.StreamOptionShadowOrigin): origin},
	}}
	catalog := &clientCatalog{client: client}

	_, holds, err := catalog.findTopic(context.Background(), shadow, "events")

	require.NoError(t, err)
	assert.False(t, holds)
	assert.Equal(t, 1, client.topicReads)
}

func TestClientCatalog_CreatesAMissingGroup(t *testing.T) {
	client := &nilTopicClient{}
	name, err := iggcon.NewIdentifier("readers")
	require.NoError(t, err)
	catalog := &clientCatalog{client: client, consumer: iggcon.NewGroupConsumer(name), group: "readers"}

	err = catalog.createGroup(context.Background(), identifier(t, 1), identifier(t, 2))

	require.NoError(t, err)
	assert.Equal(t, []string{"readers"}, client.groupReads)
	assert.Equal(t, []string{"readers"}, client.createdGroups)
}

// nilTopicClient holds one stream and answers a missing topic or group as the TCP client does.
type nilTopicClient struct {
	iggcon.Client
	stream        iggcon.Stream
	topicReads    int
	groupReads    []string
	createdGroups []string
}

func (c *nilTopicClient) GetStream(context.Context, iggcon.Identifier) (*iggcon.StreamDetails, error) {
	return &iggcon.StreamDetails{Stream: c.stream}, nil
}

func (c *nilTopicClient) GetTopic(context.Context, iggcon.Identifier, iggcon.Identifier) (*iggcon.TopicDetails, error) {
	c.topicReads++
	return nil, nil
}

func (c *nilTopicClient) GetConsumerGroup(
	_ context.Context, _, _, groupId iggcon.Identifier,
) (*iggcon.ConsumerGroupDetails, error) {
	name, err := groupId.String()
	if err != nil {
		return nil, err
	}
	c.groupReads = append(c.groupReads, name)
	return nil, nil
}

func (c *nilTopicClient) CreateConsumerGroup(
	_ context.Context, _, _ iggcon.Identifier, name string,
) (*iggcon.ConsumerGroupDetails, error) {
	c.createdGroups = append(c.createdGroups, name)
	return &iggcon.ConsumerGroupDetails{}, nil
}
