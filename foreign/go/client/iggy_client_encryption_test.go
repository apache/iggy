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

package client

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/iggy/foreign/go/client/reader"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/klauspost/compress/s2"
)

// messageTransport records the messages sent and returns polled as the reply of each poll.
type messageTransport struct {
	iggcon.Client
	sent   []iggcon.IggyMessage
	polled []iggcon.IggyMessage
	polls  int
}

func (m *messageTransport) SendMessages(_ context.Context, _, _ iggcon.Identifier, _ iggcon.Partitioning,
	messages []iggcon.IggyMessage,
) (*iggcon.SendMessagesResponse, error) {
	m.sent = messages
	return &iggcon.SendMessagesResponse{}, nil
}

func (m *messageTransport) PollMessages(_ context.Context, _, _ iggcon.Identifier, _ uint32, _ iggcon.Consumer,
	_ iggcon.PollingStrategy, _ iggcon.PollOptions,
) (*iggcon.PolledMessage, error) {
	m.polls++
	return &iggcon.PolledMessage{Messages: m.polled, MessageCount: uint32(len(m.polled))}, nil
}

func testEncryptor(t *testing.T, fill byte) *iggcon.Aes256GcmEncryptor {
	t.Helper()
	encryptor, err := iggcon.NewAes256GcmEncryptor(bytes.Repeat([]byte{fill}, 32))
	if err != nil {
		t.Fatal(err)
	}
	return encryptor
}

func testMessage(t *testing.T, payload string, headers bool) iggcon.IggyMessage {
	t.Helper()
	var options []iggcon.IggyMessageOpt
	if headers {
		key, err := iggcon.NewHeaderKeyString("type")
		if err != nil {
			t.Fatal(err)
		}
		options = append(options, iggcon.WithUserHeaders([]iggcon.HeaderEntry{
			{Key: key, Value: iggcon.HeaderValue{Kind: iggcon.String, Value: []byte("order")}},
		}))
	}
	message, err := iggcon.NewIggyMessage([]byte(payload), options...)
	if err != nil {
		t.Fatal(err)
	}
	return message
}

func send(t *testing.T, client *IggyClient, messages []iggcon.IggyMessage) {
	t.Helper()
	if _, err := client.SendMessages(t.Context(), iggcon.Identifier{}, iggcon.Identifier{},
		iggcon.PartitionId(0), messages); err != nil {
		t.Fatalf("SendMessages: %v", err)
	}
}

func poll(client *IggyClient, options iggcon.PollOptions) (*iggcon.PolledMessage, error) {
	return client.PollMessages(context.Background(), iggcon.Identifier{}, iggcon.Identifier{}, 0,
		iggcon.DefaultConsumer(), iggcon.OffsetPollingStrategy(0), options)
}

func TestEncryptorEncryptsSentCopiesAndKeepsTheMessages(t *testing.T) {
	transport := &messageTransport{}
	encryptor := testEncryptor(t, 1)
	client := newIggyClient(transport, encryptor)
	messages := []iggcon.IggyMessage{testMessage(t, "with headers", true), testMessage(t, "without headers", false)}
	originals := []iggcon.IggyMessage{testMessage(t, "with headers", true), testMessage(t, "without headers", false)}

	send(t, client, messages)

	if len(transport.sent) != len(messages) {
		t.Fatalf("sent %d messages, want %d", len(transport.sent), len(messages))
	}
	for i, sent := range transport.sent {
		original := originals[i]
		if !bytes.Equal(messages[i].Payload, original.Payload) || !bytes.Equal(messages[i].UserHeaders, original.UserHeaders) {
			t.Fatalf("message %d was changed", i)
		}
		if bytes.Equal(sent.Payload, original.Payload) {
			t.Fatalf("message %d was sent in plaintext", i)
		}
		payload, err := encryptor.Decrypt(sent.Payload)
		if err != nil || !bytes.Equal(payload, original.Payload) {
			t.Fatalf("payload %d decrypts to %q, %v; want %q", i, payload, err, original.Payload)
		}
		if sent.Header.PayloadLength != uint32(len(sent.Payload)) ||
			sent.Header.UserHeaderLength != uint32(len(sent.UserHeaders)) {
			t.Fatalf("message %d header lengths %d and %d, want %d and %d", i, sent.Header.PayloadLength,
				sent.Header.UserHeaderLength, len(sent.Payload), len(sent.UserHeaders))
		}
		if len(original.UserHeaders) == 0 {
			if len(sent.UserHeaders) != 0 {
				t.Fatalf("message %d without user headers was sent with %d bytes of them", i, len(sent.UserHeaders))
			}
			continue
		}
		userHeaders, err := encryptor.Decrypt(sent.UserHeaders)
		if err != nil || !bytes.Equal(userHeaders, original.UserHeaders) {
			t.Fatalf("user headers %d decrypt to %x, %v; want %x", i, userHeaders, err, original.UserHeaders)
		}
	}
}

func TestEncryptorDecryptsPolledMessages(t *testing.T) {
	transport := &messageTransport{}
	sender := newIggyClient(transport, testEncryptor(t, 1))
	originals := []iggcon.IggyMessage{testMessage(t, "with headers", true), testMessage(t, "without headers", false)}
	send(t, sender, []iggcon.IggyMessage{testMessage(t, "with headers", true), testMessage(t, "without headers", false)})
	transport.polled = transport.sent

	polled, err := poll(sender, iggcon.DefaultPollOptions())
	if err != nil {
		t.Fatalf("PollMessages: %v", err)
	}
	for i, message := range polled.Messages {
		if !bytes.Equal(message.Payload, originals[i].Payload) || !bytes.Equal(message.UserHeaders, originals[i].UserHeaders) {
			t.Fatalf("message %d polled as %q with headers %x, want %q with headers %x", i,
				message.Payload, message.UserHeaders, originals[i].Payload, originals[i].UserHeaders)
		}
		if message.Header.PayloadLength != uint32(len(message.Payload)) ||
			message.Header.UserHeaderLength != uint32(len(message.UserHeaders)) {
			t.Fatalf("message %d header lengths %d and %d, want %d and %d", i, message.Header.PayloadLength,
				message.Header.UserHeaderLength, len(message.Payload), len(message.UserHeaders))
		}
	}
	if _, err := iggcon.DeserializeHeaders(polled.Messages[0].UserHeaders); err != nil {
		t.Fatalf("decrypted user headers do not parse: %v", err)
	}
}

func TestEncryptorFailsOnPolledMessagesItCannotDecrypt(t *testing.T) {
	transport := &messageTransport{}
	send(t, newIggyClient(transport, testEncryptor(t, 1)),
		[]iggcon.IggyMessage{testMessage(t, "with headers", true)})
	encrypted := transport.sent[0]
	plaintext := testMessage(t, "never encrypted", false)
	withPlainHeaders := encrypted
	withPlainHeaders.UserHeaders = testMessage(t, "", true).UserHeaders

	tests := []struct {
		name    string
		key     byte
		message iggcon.IggyMessage
	}{
		{"another key", 2, encrypted},
		{"plaintext payload", 1, plaintext},
		{"plaintext user headers", 1, withPlainHeaders},
	}
	for _, test := range tests {
		transport.polled = []iggcon.IggyMessage{test.message}
		client := newIggyClient(transport, testEncryptor(t, test.key))
		if _, err := poll(client, iggcon.DefaultPollOptions()); !errors.Is(err, ierror.ErrCannotDecryptData) {
			t.Fatalf("%s: %v, want ErrCannotDecryptData", test.name, err)
		}
	}
}

func TestEncryptorRefusesCommitOnReadBeforePolling(t *testing.T) {
	transport := &messageTransport{}
	client := newIggyClient(transport, testEncryptor(t, 1))
	options := iggcon.DefaultPollOptions()
	options.Commit = iggcon.OnReadCommit()

	if _, err := poll(client, options); !errors.Is(err, ierror.ErrInvalidConfiguration) {
		t.Fatalf("PollMessages with CommitOnRead: %v, want ErrInvalidConfiguration", err)
	}
	if transport.polls != 0 {
		t.Fatalf("the server was polled %d times", transport.polls)
	}
}

func TestWithoutEncryptorMessagesPassThrough(t *testing.T) {
	transport := &messageTransport{}
	client := &IggyClient{Client: transport}
	message := testMessage(t, "plain", true)
	send(t, client, []iggcon.IggyMessage{message})
	if !bytes.Equal(transport.sent[0].Payload, message.Payload) || !bytes.Equal(transport.sent[0].UserHeaders, message.UserHeaders) {
		t.Fatal("a client without an encryptor changed the message it sent")
	}

	transport.polled = []iggcon.IggyMessage{message}
	options := iggcon.DefaultPollOptions()
	options.Commit = iggcon.OnReadCommit()
	polled, err := poll(client, options)
	if err != nil {
		t.Fatalf("PollMessages: %v", err)
	}
	if !bytes.Equal(polled.Messages[0].Payload, message.Payload) {
		t.Fatal("a client without an encryptor changed the message it polled")
	}
}

func TestWithEncryptorSetsTheClientEncryptor(t *testing.T) {
	encryptor := testEncryptor(t, 1)
	built, err := NewIggyClient(WithEncryptor(encryptor))
	if err != nil {
		t.Fatal(err)
	}
	if got := built.(*IggyClient).encryptor; got != encryptor {
		t.Fatalf("encryptor = %v, want the one passed to WithEncryptor", got)
	}
	plain, err := NewIggyClient(WithEncryptor(nil))
	if err != nil {
		t.Fatal(err)
	}
	if plain.(*IggyClient).encryptor != nil || plain.(*IggyClient).Unwrap() == nil {
		t.Fatal("a nil encryptor must leave the client without one")
	}
}

func TestWithEncryptorRefusesAnAesEncryptorWithoutAKey(t *testing.T) {
	for _, encryptor := range []*iggcon.Aes256GcmEncryptor{nil, {}} {
		if _, err := NewIggyClient(WithEncryptor(encryptor)); !errors.Is(err, ierror.ErrInvalidConfiguration) {
			t.Fatalf("NewIggyClient: %v, want ErrInvalidConfiguration", err)
		}
	}
}

func TestPartitionReaderRefusesAClientWithAnEncryptor(t *testing.T) {
	built, err := NewIggyClient(WithEncryptor(testEncryptor(t, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if built.(*IggyClient).Unwrap() != nil {
		t.Fatal("a client with an encryptor exposes the client of the protocol")
	}
	stream, err := iggcon.NewIdentifier("stream")
	if err != nil {
		t.Fatal(err)
	}
	_, err = reader.NewPartitionReader(t.Context(), built, stream, stream, iggcon.DefaultConsumer(),
		reader.WithPartitions(0))
	if !errors.Is(err, ierror.ErrFeatureUnavailable) {
		t.Fatalf("NewPartitionReader: %v, want ErrFeatureUnavailable", err)
	}
}

type epochKey struct{}

// sessionTransport refuses a send that started before the last sign-in, as the
// TCP client does, and counts the sends that reach it. A send that was not
// started before starts in the current sign-in.
type sessionTransport struct {
	messageTransport
	epoch       int
	sends       int
	compression iggcon.IggyMessageCompression
}

func (s *sessionTransport) PayloadCompression() iggcon.IggyMessageCompression { return s.compression }

func (s *sessionTransport) SendCompressedMessages(ctx context.Context, streamId, topicId iggcon.Identifier,
	partitioning iggcon.Partitioning, messages []iggcon.IggyMessage,
) (*iggcon.SendMessagesResponse, error) {
	return s.SendMessages(ctx, streamId, topicId, partitioning, messages)
}

func (s *sessionTransport) DeferredContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithValue(ctx, epochKey{}, s.epoch), timeout)
}

func (s *sessionTransport) SessionDone(context.Context) <-chan struct{} { return nil }

func (s *sessionTransport) SessionErr(ctx context.Context) error {
	if ctx.Value(epochKey{}) != s.epoch {
		return ierror.ErrUnauthenticated
	}
	return nil
}

func (s *sessionTransport) CheckSendSize(_, _ iggcon.Identifier, _ iggcon.Partitioning, _ int, _, _ uint64) error {
	return nil
}

func (s *sessionTransport) OperationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithValue(ctx, epochKey{}, s.epoch), func() {}
}

func (s *sessionTransport) SendMessages(ctx context.Context, streamId, topicId iggcon.Identifier,
	partitioning iggcon.Partitioning, messages []iggcon.IggyMessage,
) (*iggcon.SendMessagesResponse, error) {
	if epoch, ok := ctx.Value(epochKey{}).(int); ok && epoch != s.epoch {
		return nil, ierror.ErrUnauthenticated
	}
	s.sends++
	return s.messageTransport.SendMessages(ctx, streamId, topicId, partitioning, messages)
}

// hookEncryptor counts the calls of Encrypt and Decrypt and runs before each one.
type hookEncryptor struct {
	iggcon.Encryptor
	calls  int
	before func()
}

func (h *hookEncryptor) Encrypt(data []byte) ([]byte, error) {
	h.calls++
	if h.before != nil {
		h.before()
	}
	return h.Encryptor.Encrypt(data)
}

func (h *hookEncryptor) Decrypt(data []byte) ([]byte, error) {
	h.calls++
	if h.before != nil {
		h.before()
	}
	return h.Encryptor.Decrypt(data)
}

func TestEncryptorSendStartsBeforeEncryption(t *testing.T) {
	transport := &sessionTransport{}
	encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1), before: func() { transport.epoch++ }}
	client := newIggyClient(transport, encryptor)

	_, err := client.SendMessages(t.Context(), iggcon.Identifier{}, iggcon.Identifier{},
		iggcon.PartitionId(0), []iggcon.IggyMessage{testMessage(t, "payload", false)})
	if !errors.Is(err, ierror.ErrUnauthenticated) {
		t.Fatalf("SendMessages after a sign-in during encryption: %v, want ErrUnauthenticated", err)
	}
	if transport.sends != 0 {
		t.Fatalf("the send went out under the new sign-in")
	}
}

// A send whose sign-in ends during encryption encrypts nothing more.
func TestEncryptorSendEndsWithItsSignIn(t *testing.T) {
	for _, test := range []struct {
		name  string
		endAt int
	}{
		{"in the first payload", 1},
		{"in the first user headers", 2},
		{"in the last payload", 3},
		{"in the last user headers", 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			transport := &sessionTransport{}
			encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1)}
			encryptor.before = func() {
				if encryptor.calls == test.endAt {
					transport.epoch++
				}
			}

			_, err := newIggyClient(transport, encryptor).SendMessages(t.Context(), iggcon.Identifier{}, iggcon.Identifier{},
				iggcon.PartitionId(0), []iggcon.IggyMessage{testMessage(t, "first", true), testMessage(t, "second", true)})
			if !errors.Is(err, ierror.ErrUnauthenticated) {
				t.Fatalf("SendMessages: %v, want ErrUnauthenticated", err)
			}
			if encryptor.calls != test.endAt || transport.sends != 0 {
				t.Fatalf("Encrypt ran %d times with %d sends, want %d and 0", encryptor.calls, transport.sends, test.endAt)
			}
		})
	}
}

func TestEncryptorSendCompressesEachEncryptedPayloadOnce(t *testing.T) {
	for _, compression := range []iggcon.IggyMessageCompression{
		iggcon.MESSAGE_COMPRESSION_S2, iggcon.MESSAGE_COMPRESSION_S2_BETTER, iggcon.MESSAGE_COMPRESSION_S2_BEST,
	} {
		t.Run(string(compression), func(t *testing.T) {
			transport := &sessionTransport{compression: compression}
			encryptor := testEncryptor(t, 1)
			messages := []iggcon.IggyMessage{{}, testMessage(t, "first", true), testMessage(t, strings.Repeat("second", 100), false)}

			send(t, newIggyClient(transport, encryptor), messages)

			for i, sent := range transport.sent {
				ciphertext, err := s2.Decode(nil, sent.Payload)
				if err != nil {
					t.Fatalf("payload %d is not S2: %v", i, err)
				}
				payload, err := encryptor.Decrypt(ciphertext)
				if err != nil || !bytes.Equal(payload, messages[i].Payload) {
					t.Fatalf("payload %d decrypts to %q, %v; want %q", i, payload, err, messages[i].Payload)
				}
				if sent.Header.PayloadLength != uint32(len(sent.Payload)) {
					t.Fatalf("payload %d has the header length %d, want %d", i, sent.Header.PayloadLength, len(sent.Payload))
				}
			}
		})
	}
}

// The output of a custom encryptor can compress well. The batch then keeps
// only the compressed bytes and not the longer buffer that S2 writes to.
func TestEncryptorSendKeepsOnlyTheCompressedBytes(t *testing.T) {
	const length = 1 << 20
	transport := &sessionTransport{compression: iggcon.MESSAGE_COMPRESSION_S2}
	client := newIggyClient(transport, &reusingEncryptor{})
	messages := []iggcon.IggyMessage{{Payload: make([]byte, length)}, {}, {Payload: bytes.Repeat([]byte{1}, length)}}

	send(t, client, messages)

	for i, sent := range transport.sent {
		if len(messages[i].Payload) == 0 {
			if len(sent.Payload) != 0 {
				t.Fatalf("the empty payload %d was sent as %d bytes", i, len(sent.Payload))
			}
			continue
		}
		payload, err := s2.Decode(nil, sent.Payload)
		if err != nil || !bytes.Equal(payload, messages[i].Payload) {
			t.Fatalf("payload %d decodes to %d bytes, %v", i, len(payload), err)
		}
		if cap(sent.Payload) > length/4 {
			t.Fatalf("payload %d of %d bytes holds %d", i, len(sent.Payload), cap(sent.Payload))
		}
	}
}

func TestEncryptorSendStopsWhenTheContextEnds(t *testing.T) {
	withHeaders, withoutHeaders := testMessage(t, "first", true), testMessage(t, "second", false)
	tests := []struct {
		name string
		// cancelAt is the call of Encrypt that the context ends in, 0 for before the send.
		cancelAt int
		messages []iggcon.IggyMessage
	}{
		{"before the batch", 0, []iggcon.IggyMessage{withHeaders}},
		{"before the user headers", 1, []iggcon.IggyMessage{withHeaders}},
		{"between messages", 2, []iggcon.IggyMessage{withHeaders, withoutHeaders}},
		{"in the last payload", 1, []iggcon.IggyMessage{withoutHeaders}},
		{"in the last user headers", 2, []iggcon.IggyMessage{withHeaders}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			transport := &messageTransport{}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1)}
			encryptor.before = func() {
				if encryptor.calls == test.cancelAt {
					cancel()
				}
			}
			if test.cancelAt == 0 {
				cancel()
			}
			client := newIggyClient(transport, encryptor)

			_, err := client.SendMessages(ctx, iggcon.Identifier{}, iggcon.Identifier{}, iggcon.PartitionId(0), test.messages)
			if !errors.Is(err, ierror.ErrTransientNotAccepted) {
				t.Fatalf("SendMessages: %v, want ErrTransientNotAccepted", err)
			}
			if encryptor.calls != test.cancelAt {
				t.Fatalf("Encrypt ran %d times, want %d", encryptor.calls, test.cancelAt)
			}
			if transport.sent != nil {
				t.Fatal("the batch was sent")
			}
		})
	}
}

func TestEncryptorSendWithAnEndedContextAllocatesNoBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	client := newIggyClient(&messageTransport{}, testEncryptor(t, 1))
	messages := make([]iggcon.IggyMessage, 1024)
	partitioning := iggcon.PartitionId(0)

	allocs := testing.AllocsPerRun(10, func() {
		if _, err := client.SendMessages(ctx, iggcon.Identifier{}, iggcon.Identifier{},
			partitioning, messages); !errors.Is(err, ierror.ErrTransientNotAccepted) {
			t.Fatalf("SendMessages: %v, want ErrTransientNotAccepted", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("a send with an ended context made %v allocations, want 0", allocs)
	}
}

func TestEncryptorPollStopsWhenTheContextEnds(t *testing.T) {
	transport := &messageTransport{}
	send(t, newIggyClient(transport, testEncryptor(t, 1)),
		[]iggcon.IggyMessage{testMessage(t, "first", true), testMessage(t, "second", true)})
	sent := transport.sent
	withoutHeaders := slices.Clone(sent[:1])
	withoutHeaders[0].UserHeaders = nil

	for _, test := range []struct {
		name     string
		cancelAt int
		messages []iggcon.IggyMessage
	}{
		{"before the user headers", 1, sent},
		{"between messages", 2, sent},
		{"before the last user headers", 3, sent},
		{"in the last user headers", 4, sent},
		{"in the last payload", 1, withoutHeaders},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1)}
			encryptor.before = func() {
				if encryptor.calls == test.cancelAt {
					cancel()
				}
			}
			transport := &messageTransport{polled: slices.Clone(test.messages)}
			client := newIggyClient(transport, encryptor)

			polled, err := client.PollMessages(ctx, iggcon.Identifier{}, iggcon.Identifier{}, 0,
				iggcon.DefaultConsumer(), iggcon.OffsetPollingStrategy(0), iggcon.DefaultPollOptions())
			if polled != nil || !errors.Is(err, ierror.ErrTransientNotAccepted) {
				t.Fatalf("PollMessages: %v, %v, want ErrTransientNotAccepted", polled, err)
			}
			if encryptor.calls != test.cancelAt {
				t.Fatalf("Decrypt ran %d times, want %d", encryptor.calls, test.cancelAt)
			}
		})
	}
}

func TestEncryptorPollTimeoutCoversDecryption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := &messageTransport{}
		send(t, newIggyClient(transport, testEncryptor(t, 1)),
			[]iggcon.IggyMessage{testMessage(t, "first", false), testMessage(t, "second", false)})
		transport.polled = transport.sent
		options := iggcon.WaitPollOptions(time.Second)
		encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1), before: func() { time.Sleep(options.RequestTimeout() + time.Second) }}

		_, err := poll(newIggyClient(transport, encryptor), options)
		if !errors.Is(err, ierror.ErrTransientNotAccepted) {
			t.Fatalf("PollMessages: %v, want ErrTransientNotAccepted", err)
		}
		if encryptor.calls != 1 {
			t.Fatalf("Decrypt ran %d times, want 1", encryptor.calls)
		}
	})
}

func TestEncryptorRefusesANilContext(t *testing.T) {
	transport := &messageTransport{}
	client := newIggyClient(transport, testEncryptor(t, 1))
	var ctx context.Context

	if _, err := client.SendMessages(ctx, iggcon.Identifier{}, iggcon.Identifier{}, iggcon.PartitionId(0),
		[]iggcon.IggyMessage{testMessage(t, "payload", false)}); !errors.Is(err, ierror.ErrNilContext) {
		t.Fatalf("SendMessages: %v, want ErrNilContext", err)
	}
	if _, err := client.PollMessages(ctx, iggcon.Identifier{}, iggcon.Identifier{}, 0, iggcon.DefaultConsumer(),
		iggcon.OffsetPollingStrategy(0), iggcon.DefaultPollOptions()); !errors.Is(err, ierror.ErrNilContext) {
		t.Fatalf("PollMessages: %v, want ErrNilContext", err)
	}
	if transport.sent != nil || transport.polls != 0 {
		t.Fatal("a call without a context reached the server")
	}
}

// inPlaceEncryptor flips the bits of its input and returns the same slice.
type inPlaceEncryptor struct{ iggcon.Encryptor }

func (inPlaceEncryptor) Encrypt(data []byte) ([]byte, error) {
	for i := range data {
		data[i] ^= 0xff
	}
	return data, nil
}

// failingTransport fails every send.
type failingTransport struct{ iggcon.Client }

func (failingTransport) SendMessages(context.Context, iggcon.Identifier, iggcon.Identifier, iggcon.Partitioning,
	[]iggcon.IggyMessage,
) (*iggcon.SendMessagesResponse, error) {
	return nil, ierror.ErrInvalidConfiguration
}

func TestEncryptorThatWritesInPlaceKeepsTheMessages(t *testing.T) {
	client := newIggyClient(failingTransport{}, inPlaceEncryptor{})
	messages := []iggcon.IggyMessage{testMessage(t, "payload", true)}
	original := testMessage(t, "payload", true)

	if _, err := client.SendMessages(t.Context(), iggcon.Identifier{}, iggcon.Identifier{},
		iggcon.PartitionId(0), messages); err == nil {
		t.Fatal("SendMessages succeeded through a failing transport")
	}
	if !bytes.Equal(messages[0].Payload, original.Payload) || !bytes.Equal(messages[0].UserHeaders, original.UserHeaders) {
		t.Fatal("the encryptor changed the caller's message")
	}
}

// Only the output is allocated for the built-in encryptor, which never writes to its input.
func TestBuiltInEncryptorGetsThePayloadWithoutACopy(t *testing.T) {
	encryptor := testEncryptor(t, 1)
	payload := make([]byte, 4096)
	direct := testing.AllocsPerRun(100, func() {
		if _, err := encryptor.Encrypt(payload); err != nil {
			t.Fatal(err)
		}
	})
	client := newIggyClient(&messageTransport{}, encryptor)
	through := testing.AllocsPerRun(100, func() {
		if _, err := client.encrypt(t.Context(), nil, payload); err != nil {
			t.Fatal(err)
		}
	})
	if through != direct {
		t.Fatalf("encrypting through the client made %v allocations, want %v", through, direct)
	}
}

// Encryption adds a nonce and a tag, so a message within the limits can end up above them.
func TestEncryptorRefusesMessagesAboveTheLimitsOnceEncrypted(t *testing.T) {
	const overhead = 12 + 16
	for _, test := range []struct {
		name                 string
		payload, userHeaders int
		want                 error
	}{
		{"largest payload", iggcon.MaxPayloadSize - overhead, 0, nil},
		{"payload too big", iggcon.MaxPayloadSize - overhead + 1, 0, ierror.ErrTooBigMessagePayload},
		{"largest user headers", 1, iggcon.MaxUserHeadersSize - overhead, nil},
		{"user headers too big", 1, iggcon.MaxUserHeadersSize - overhead + 1, ierror.ErrTooBigUserHeaders},
	} {
		t.Run(test.name, func(t *testing.T) {
			transport := &messageTransport{}
			client := newIggyClient(transport, testEncryptor(t, 1))
			message := iggcon.IggyMessage{Payload: make([]byte, test.payload), UserHeaders: make([]byte, test.userHeaders)}

			_, err := client.SendMessages(t.Context(), iggcon.Identifier{}, iggcon.Identifier{},
				iggcon.PartitionId(0), []iggcon.IggyMessage{message})
			if !errors.Is(err, test.want) {
				t.Fatalf("SendMessages: %v, want %v", err, test.want)
			}
			if sent := transport.sent != nil; sent != (test.want == nil) {
				t.Fatalf("the batch was sent: %t", sent)
			}
		})
	}
}

// appendingEncryptor leaves data as it is, but appends a scratch byte to its input.
type appendingEncryptor struct{ iggcon.Encryptor }

func (appendingEncryptor) Decrypt(data []byte) ([]byte, error) {
	return append(data, 0xff)[:len(data)], nil
}

// The payload and the user headers of a polled message lie in one buffer.
func TestEncryptorThatAppendsToItsInputKeepsTheNextField(t *testing.T) {
	buffer := []byte("payloadheadersnext")
	transport := &messageTransport{polled: []iggcon.IggyMessage{
		{Payload: buffer[:7], UserHeaders: buffer[7:14]},
		{Payload: buffer[14:]},
	}}

	polled, err := poll(newIggyClient(transport, appendingEncryptor{}), iggcon.DefaultPollOptions())
	if err != nil {
		t.Fatalf("PollMessages: %v", err)
	}
	if got := string(polled.Messages[0].UserHeaders); got != "headers" {
		t.Fatalf("user headers = %q, want %q", got, "headers")
	}
	if got := string(polled.Messages[1].Payload); got != "next" {
		t.Fatalf("second payload = %q, want %q", got, "next")
	}
}

// A poll whose sign-in ends during decryption returns no messages of it.
func TestEncryptorPollEndsWithItsSignIn(t *testing.T) {
	for _, test := range []struct {
		name    string
		headers bool
		endAt   int
	}{
		{"before the user headers", true, 1},
		{"in the last user headers", true, 2},
		{"in the last payload", false, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			transport := &sessionTransport{}
			send(t, newIggyClient(transport, testEncryptor(t, 1)),
				[]iggcon.IggyMessage{testMessage(t, "payload", test.headers)})
			transport.polled = transport.sent
			encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1)}
			encryptor.before = func() {
				if encryptor.calls == test.endAt {
					transport.epoch++
				}
			}

			polled, err := poll(newIggyClient(transport, encryptor), iggcon.DefaultPollOptions())
			if polled != nil || !errors.Is(err, ierror.ErrUnauthenticated) {
				t.Fatalf("PollMessages: %v, %v, want ErrUnauthenticated", polled, err)
			}
			if encryptor.calls != test.endAt {
				t.Fatalf("Decrypt ran %d times, want %d", encryptor.calls, test.endAt)
			}
		})
	}
}

// reusingEncryptor returns its input in a buffer that its next call overwrites.
type reusingEncryptor struct{ buffer []byte }

func (r *reusingEncryptor) Encrypt(data []byte) ([]byte, error) {
	r.buffer = append(r.buffer[:0], data...)
	return r.buffer, nil
}

func (r *reusingEncryptor) Decrypt(data []byte) ([]byte, error) { return r.Encrypt(data) }

func TestEncryptorThatReusesItsOutputKeepsEachMessage(t *testing.T) {
	transport := &messageTransport{}
	client := newIggyClient(transport, &reusingEncryptor{buffer: make([]byte, 0, 1024)})
	messages := []iggcon.IggyMessage{testMessage(t, "first", true), testMessage(t, "other", true)}
	check := func(step string, got []iggcon.IggyMessage) {
		t.Helper()
		for i := range messages {
			if !bytes.Equal(got[i].Payload, messages[i].Payload) || !bytes.Equal(got[i].UserHeaders, messages[i].UserHeaders) {
				t.Fatalf("%s message %d is %q with headers %x, want %q with headers %x", step, i,
					got[i].Payload, got[i].UserHeaders, messages[i].Payload, messages[i].UserHeaders)
			}
		}
	}

	send(t, client, messages)
	check("sent", transport.sent)

	transport.polled = slices.Clone(messages)
	polled, err := poll(client, iggcon.DefaultPollOptions())
	if err != nil {
		t.Fatalf("PollMessages: %v", err)
	}
	check("polled", polled.Messages)
}

func TestEncryptorKeepsTheMessageIdsOfABatchSentTwice(t *testing.T) {
	transport := &messageTransport{}
	client := newIggyClient(transport, testEncryptor(t, 1))
	messages := []iggcon.IggyMessage{testMessage(t, "first", false), testMessage(t, "second", false)}
	chosen := iggcon.MessageID{7}
	messages[1].Header.Id = chosen

	send(t, client, messages)
	first := transport.sent
	send(t, client, messages)

	for i, sent := range transport.sent {
		if sent.Header.Id == (iggcon.MessageID{}) || sent.Header.Id != first[i].Header.Id {
			t.Fatalf("message %d was sent with the ids %x and %x", i, first[i].Header.Id, sent.Header.Id)
		}
	}
	if first[1].Header.Id != chosen {
		t.Fatalf("the id of the caller became %x, want %x", first[1].Header.Id, chosen)
	}
}

// Copies of one client share the lock, so no call overwrites the result of another.
func TestEncryptorThatReusesItsOutputServesConcurrentCalls(t *testing.T) {
	encryptor := &reusingEncryptor{buffer: make([]byte, 0, 1024)}
	shared := newIggyClient(&messageTransport{}, encryptor)
	var calls sync.WaitGroup
	for i := range 8 {
		transport := &messageTransport{}
		client := *shared
		client.Client = transport
		want := testMessage(t, strings.Repeat(string(rune('a'+i)), 512), true)
		check := func(step string, got iggcon.IggyMessage) {
			if !bytes.Equal(got.Payload, want.Payload) || !bytes.Equal(got.UserHeaders, want.UserHeaders) {
				t.Errorf("client %d %s %.8q with headers %x, want %.8q with headers %x", i, step,
					got.Payload, got.UserHeaders, want.Payload, want.UserHeaders)
			}
		}
		calls.Go(func() {
			for range 200 {
				if _, err := client.SendMessages(t.Context(), iggcon.Identifier{}, iggcon.Identifier{},
					iggcon.PartitionId(0), []iggcon.IggyMessage{want}); err != nil {
					t.Errorf("SendMessages: %v", err)
					return
				}
				check("sent", transport.sent[0])
				transport.polled = []iggcon.IggyMessage{want}
				polled, err := poll(&client, iggcon.DefaultPollOptions())
				if err != nil {
					t.Errorf("PollMessages: %v", err)
					return
				}
				check("polled", polled.Messages[0])
			}
		})
	}
	calls.Wait()
}

func TestEncryptorTurnEndsWithTheContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1), before: func() { <-release }}
		client := newIggyClient(&messageTransport{}, encryptor)
		var first sync.WaitGroup
		first.Go(func() {
			if _, err := client.encrypt(t.Context(), nil, []byte("first")); err != nil {
				t.Errorf("first call: %v", err)
			}
		})
		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := client.SendMessages(ctx, iggcon.Identifier{}, iggcon.Identifier{}, iggcon.PartitionId(0),
			[]iggcon.IggyMessage{testMessage(t, "second", false)})
		if !errors.Is(err, ierror.ErrTransientNotAccepted) {
			t.Fatalf("SendMessages: %v, want ErrTransientNotAccepted", err)
		}
		if encryptor.calls != 1 {
			t.Fatalf("Encrypt ran %d times, want 1", encryptor.calls)
		}
		close(release)
		first.Wait()
		if _, err := client.encrypt(t.Context(), nil, []byte("third")); err != nil {
			t.Fatalf("a call after the turn ended: %v", err)
		}
	})
}

func TestEncryptorWaitsForItsTurnWithoutACopyOfThePayload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const waiters, length = 16, 1 << 20
		release := make(chan struct{})
		encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1), before: func() { <-release }}
		client := newIggyClient(&messageTransport{}, encryptor)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		payload := make([]byte, length)
		var calls sync.WaitGroup
		calls.Go(func() {
			if _, err := client.encrypt(t.Context(), nil, []byte("first")); err != nil {
				t.Errorf("first call: %v", err)
			}
		})
		synctest.Wait()

		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range waiters {
			calls.Go(func() {
				if _, err := client.encrypt(ctx, nil, payload); !errors.Is(err, ierror.ErrTransientNotAccepted) {
					t.Errorf("a call that ended before its turn: %v, want ErrTransientNotAccepted", err)
				}
			})
		}
		synctest.Wait()
		runtime.ReadMemStats(&after)
		cancel()
		synctest.Wait()
		close(release)
		calls.Wait()
		if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= length {
			t.Fatalf("%d waiting calls allocated %d bytes", waiters, allocated)
		}
		if encryptor.calls != 1 {
			t.Fatalf("Encrypt ran %d times, want 1", encryptor.calls)
		}
	})
}

// A free turn and an ended context are ready at once, and select picks either.
func TestEncryptorDoesNotRunForAnEndedContext(t *testing.T) {
	encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1)}
	client := newIggyClient(&messageTransport{}, encryptor)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for range 100 {
		if _, err := client.encrypt(ctx, nil, []byte("payload")); !errors.Is(err, ierror.ErrTransientNotAccepted) {
			t.Fatalf("encrypt: %v, want ErrTransientNotAccepted", err)
		}
		if _, err := client.decrypt(ctx, nil, []byte("payload")); !errors.Is(err, ierror.ErrTransientNotAccepted) {
			t.Fatalf("decrypt: %v, want ErrTransientNotAccepted", err)
		}
	}
	if encryptor.calls != 0 {
		t.Fatalf("the encryptor ran %d times, want 0", encryptor.calls)
	}
}

func TestEncryptorDoesNotRunForASignInThatEndedBeforeItsTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1), before: func() { <-release }}
		transport := &sessionTransport{}
		client := newIggyClient(transport, encryptor)
		var calls sync.WaitGroup
		calls.Go(func() {
			if _, err := client.encrypt(t.Context(), nil, []byte("first")); err != nil {
				t.Errorf("first call: %v", err)
			}
		})
		synctest.Wait()
		calls.Go(func() {
			_, err := client.SendMessages(t.Context(), iggcon.Identifier{}, iggcon.Identifier{}, iggcon.PartitionId(0),
				[]iggcon.IggyMessage{testMessage(t, "second", false)})
			if !errors.Is(err, ierror.ErrUnauthenticated) {
				t.Errorf("SendMessages: %v, want ErrUnauthenticated", err)
			}
		})
		synctest.Wait()
		transport.epoch++
		close(release)
		calls.Wait()
		if encryptor.calls != 1 || transport.sends != 0 {
			t.Fatalf("Encrypt ran %d times with %d sends, want 1 and 0", encryptor.calls, transport.sends)
		}
	})
}

// The messages share their bytes, so only their ciphertext would take gigabytes.
func TestEncryptorRefusesABatchAboveTheRequestLimitBeforeEncryptingIt(t *testing.T) {
	const mib = 1 << 20
	identifier, err := iggcon.NewIdentifier(uint32(1))
	if err != nil {
		t.Fatal(err)
	}
	sharedPayload := slices.Repeat([]iggcon.IggyMessage{{Payload: make([]byte, mib)}}, 2048)
	sharedHeaders := slices.Repeat([]iggcon.IggyMessage{{Payload: []byte{1}, UserHeaders: make([]byte, 64<<10)}}, 1024)
	// Each field fits, but 26 bytes of request metadata make the frame too long.
	metadata := slices.Repeat([]iggcon.IggyMessage{{Payload: make([]byte, 33_554_100)}}, 2)

	for _, test := range []struct {
		name        string
		messages    []iggcon.IggyMessage
		compression iggcon.IggyMessageCompression
		custom      bool
		// calls is how often a custom encryptor runs before the size shows.
		calls        int
		maxAllocated uint64
	}{
		{"payloads", sharedPayload, iggcon.MESSAGE_COMPRESSION_NONE, false, 0, mib},
		{"user headers", sharedHeaders, iggcon.MESSAGE_COMPRESSION_NONE, false, 0, mib},
		{"user headers with S2", sharedHeaders, iggcon.MESSAGE_COMPRESSION_S2, false, 0, mib},
		{"payloads with S2", sharedPayload, iggcon.MESSAGE_COMPRESSION_S2, false, 0, 256 * mib},
		{"payloads with better S2", sharedPayload, iggcon.MESSAGE_COMPRESSION_S2_BETTER, false, 0, 256 * mib},
		{"payloads with best S2", sharedPayload, iggcon.MESSAGE_COMPRESSION_S2_BEST, false, 0, 256 * mib},
		{"request metadata", metadata, iggcon.MESSAGE_COMPRESSION_NONE, false, 0, mib},
		{"payloads through a wrapper", sharedPayload, iggcon.MESSAGE_COMPRESSION_NONE, true, 64, 256 * mib},
		{"payloads with S2 through a wrapper", sharedPayload, iggcon.MESSAGE_COMPRESSION_S2, true, 64, 384 * mib},
		{"user headers with S2 through a wrapper", sharedHeaders, iggcon.MESSAGE_COMPRESSION_S2, true, 2 * 1023, 256 * mib},
		{"request metadata through a wrapper", metadata, iggcon.MESSAGE_COMPRESSION_NONE, true, 2, 256 * mib},
	} {
		t.Run(test.name, func(t *testing.T) {
			builtIn := testEncryptor(t, 1)
			wrapper := &hookEncryptor{Encryptor: builtIn}
			var encryptor iggcon.Encryptor = builtIn
			if test.custom {
				encryptor = wrapper
			}
			built, err := NewIggyClient(WithEncryptor(encryptor))
			if err != nil {
				t.Fatal(err)
			}
			client := built.(*IggyClient)
			client.Client.(*tcp.IggyTcpClient).MessageCompression = test.compression

			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err = client.SendMessages(t.Context(), identifier, identifier, iggcon.PartitionId(0), test.messages)
			runtime.ReadMemStats(&after)
			if !errors.Is(err, ierror.ErrInvalidSizeBytes) {
				t.Fatalf("SendMessages: %v, want ErrInvalidSizeBytes", err)
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > test.maxAllocated {
				t.Fatalf("the refused send allocated %d bytes", allocated)
			}
			if wrapper.calls != test.calls {
				t.Fatalf("Encrypt ran %d times, want %d", wrapper.calls, test.calls)
			}
		})
	}
}

func TestEncryptorTurnEndsWithItsSession(t *testing.T) {
	for _, operation := range []string{"encrypt", "decrypt"} {
		t.Run(operation, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				defer close(release)
				encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1), before: func() { <-release }}
				transport := tcp.NewIggyTcpClient(nil)
				client := newIggyClient(transport, encryptor)
				go func() { _, _ = client.encrypt(t.Context(), nil, []byte("active")) }()
				synctest.Wait()
				ctx, cancel := transport.OperationContext(t.Context())
				defer cancel()
				result := make(chan error, 1)
				go func() {
					var err error
					if operation == "encrypt" {
						_, err = client.encrypt(ctx, transport, []byte("waiting"))
					} else {
						_, err = client.decrypt(ctx, transport, []byte("waiting"))
					}
					result <- err
				}()
				synctest.Wait()
				if err := transport.Disconnect(); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				select {
				case err := <-result:
					if !errors.Is(err, ierror.ErrUnauthenticated) {
						t.Fatalf("waiting call: %v, want ErrUnauthenticated", err)
					}
				default:
					t.Fatal("waiting call did not end with its session")
				}
				if ctx.Err() != nil || encryptor.calls != 1 {
					t.Fatalf("context error %v and %d encryptor calls, want nil and 1", ctx.Err(), encryptor.calls)
				}
			})
		})
	}
}

func TestEncryptorPollKeepsCallErrorsWhenDecryptionFails(t *testing.T) {
	for _, field := range []string{"payload", "user headers"} {
		for _, ended := range []string{"session", "context"} {
			t.Run(field+"/"+ended, func(t *testing.T) {
				transport := &sessionTransport{}
				send(t, newIggyClient(transport, testEncryptor(t, 1)), []iggcon.IggyMessage{testMessage(t, "payload", true)})
				transport.polled = transport.sent
				endAt := 1
				if field == "user headers" {
					endAt = 2
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1)}
				encryptor.before = func() {
					if encryptor.calls != endAt {
						return
					}
					if field == "payload" {
						transport.polled[0].Payload[0] ^= 1
					} else {
						transport.polled[0].UserHeaders[0] ^= 1
					}
					if ended == "session" {
						transport.epoch++
					} else {
						cancel()
					}
				}
				polled, err := newIggyClient(transport, encryptor).PollMessages(ctx, iggcon.Identifier{}, iggcon.Identifier{}, 0,
					iggcon.DefaultConsumer(), iggcon.OffsetPollingStrategy(0), iggcon.DefaultPollOptions())
				var want error = ierror.ErrTransientNotAccepted
				if ended == "session" {
					want = ierror.ErrUnauthenticated
				}
				if polled != nil || !errors.Is(err, want) || errors.Is(err, ierror.ErrCannotDecryptData) {
					t.Fatalf("PollMessages: %v, %v, want %v", polled, err, want)
				}
			})
		}
	}
}

func TestEncryptorRefusesOversizedHeadersBeforeCustomEncryption(t *testing.T) {
	encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1)}
	built, err := NewIggyClient(WithTcp(tcp.WithPendingOperations(1, 1<<20)), WithEncryptor(encryptor))
	if err != nil {
		t.Fatal(err)
	}
	identifier, err := iggcon.NewIdentifier(uint32(1))
	if err != nil {
		t.Fatal(err)
	}
	messages := make([]iggcon.IggyMessage, 22_000)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = built.SendMessages(t.Context(), identifier, identifier, iggcon.PartitionId(0), messages)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ierror.ErrInvalidSizeBytes) || encryptor.calls != 0 {
		t.Fatalf("SendMessages: %v with %d encryptor calls, want ErrInvalidSizeBytes and 0", err, encryptor.calls)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= 1<<20 {
		t.Fatalf("rejected headers allocated %d bytes", allocated)
	}
}

func TestCustomEncryptorDoesNotCopyAResultAfterFailure(t *testing.T) {
	result := make([]byte, 1<<20)
	for _, failure := range []string{"cipher", "context", "session"} {
		t.Run(failure, func(t *testing.T) {
			transport := &sessionTransport{}
			client := newIggyClient(transport, testEncryptor(t, 1))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx, end := transport.OperationContext(ctx)
			defer end()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			got, err := client.callCustom(ctx, transport, func() ([]byte, error) {
				switch failure {
				case "context":
					cancel()
				case "session":
					transport.epoch++
				}
				return result, ierror.ErrCannotEncryptData
			})
			runtime.ReadMemStats(&after)
			var want error = ierror.ErrCannotEncryptData
			switch failure {
			case "context":
				want = ierror.ErrTransientNotAccepted
			case "session":
				want = ierror.ErrUnauthenticated
			}
			if got != nil || !errors.Is(err, want) {
				t.Fatalf("callCustom: %d bytes and %v, want nil and %v", len(got), err, want)
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= uint64(len(result)) {
				t.Fatalf("discarded result allocated %d bytes", allocated)
			}
		})
	}
}

func TestEncryptorRefusesAutoCommitBeforePolling(t *testing.T) {
	transport := &messageTransport{}
	client := newIggyClient(transport, testEncryptor(t, 1))
	options := iggcon.DefaultPollOptions()
	options.Commit = iggcon.AutoCommitPolicy(iggcon.DefaultAutoCommit())
	_, err := poll(client, options)
	if !errors.Is(err, ierror.ErrInvalidConfiguration) || !strings.Contains(err.Error(), "ManualCommit") {
		t.Fatalf("PollMessages: %v, want ErrInvalidConfiguration with ManualCommit guidance", err)
	}
	if transport.polls != 0 {
		t.Fatalf("server polled %d times, want 0", transport.polls)
	}
}
