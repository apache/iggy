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
	"testing"

	"github.com/apache/iggy/foreign/go/client/reader"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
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
	client := &IggyClient{Client: transport, encryptor: encryptor}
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
	sender := &IggyClient{Client: transport, encryptor: testEncryptor(t, 1)}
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
	send(t, &IggyClient{Client: transport, encryptor: testEncryptor(t, 1)},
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
		client := &IggyClient{Client: transport, encryptor: testEncryptor(t, test.key)}
		if _, err := poll(client, iggcon.DefaultPollOptions()); !errors.Is(err, ierror.ErrCannotDecryptData) {
			t.Fatalf("%s: %v, want ErrCannotDecryptData", test.name, err)
		}
	}
}

func TestEncryptorRefusesCommitOnReadBeforePolling(t *testing.T) {
	transport := &messageTransport{}
	client := &IggyClient{Client: transport, encryptor: testEncryptor(t, 1)}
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
	epoch int
	sends int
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

// hookEncryptor runs before each call of Encrypt.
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

func TestEncryptorSendStartsBeforeEncryption(t *testing.T) {
	transport := &sessionTransport{}
	encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1), before: func() { transport.epoch++ }}
	client := IggyClient{Client: transport, encryptor: encryptor}

	_, err := client.SendMessages(t.Context(), iggcon.Identifier{}, iggcon.Identifier{},
		iggcon.PartitionId(0), []iggcon.IggyMessage{testMessage(t, "payload", false)})
	if !errors.Is(err, ierror.ErrUnauthenticated) {
		t.Fatalf("SendMessages after a sign-in during encryption: %v, want ErrUnauthenticated", err)
	}
	if transport.sends != 0 {
		t.Fatalf("the send went out under the new sign-in")
	}
}

func TestEncryptorSendStopsWhenTheContextEnds(t *testing.T) {
	tests := []struct {
		name        string
		cancelFirst bool
		wantCalls   int
	}{
		{"before the batch", true, 0},
		{"between messages", false, 1},
	}
	for _, test := range tests {
		transport := &messageTransport{}
		ctx, cancel := context.WithCancel(context.Background())
		encryptor := &hookEncryptor{Encryptor: testEncryptor(t, 1), before: cancel}
		if test.cancelFirst {
			cancel()
		}
		client := IggyClient{Client: transport, encryptor: encryptor}
		messages := []iggcon.IggyMessage{testMessage(t, "first", false), testMessage(t, "second", false)}

		_, err := client.SendMessages(ctx, iggcon.Identifier{}, iggcon.Identifier{}, iggcon.PartitionId(0), messages)
		cancel()
		if !errors.Is(err, ierror.ErrTransientNotAccepted) {
			t.Fatalf("%s: %v, want ErrTransientNotAccepted", test.name, err)
		}
		if encryptor.calls != test.wantCalls {
			t.Fatalf("%s: Encrypt ran %d times, want %d", test.name, encryptor.calls, test.wantCalls)
		}
		if transport.sent != nil {
			t.Fatalf("%s: the batch was sent", test.name)
		}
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
	client := IggyClient{Client: failingTransport{}, encryptor: inPlaceEncryptor{}}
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
