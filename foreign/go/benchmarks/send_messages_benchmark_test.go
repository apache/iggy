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

package benchmarks

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/apache/iggy/foreign/go/client"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"github.com/google/uuid"
)

const (
	messagesCount    = 1000
	messagesBatch    = 1000
	messageSize      = 1000
	producerCount    = 10
	startingStreamId = 100
	topicName        = "benchmarkTopic"
)

func BenchmarkSendMessage(b *testing.B) {
	rand.New(rand.NewSource(42)) // Seed the random number generator for consistent results
	clients := make([]iggcon.Client, producerCount)
	streamIds := make([]uint32, producerCount)

	for i := 0; i < producerCount; i++ {
		cli, err := client.NewIggyClient(
			client.WithTcp(
				tcp.WithServerAddress("127.0.0.1:8090"),
			),
		)
		if err != nil {
			panic("COULD NOT CREATE MESSAGE STREAM")
		}
		if err = cli.Connect(context.Background()); err != nil {
			panic("COULD NOT CONNECT")
		}
		_, err = cli.LoginUser(context.Background(), "iggy", "iggy")
		if err != nil {
			panic("COULD NOT LOG IN")
		}
		clients[i] = cli
	}

	for index, value := range clients {
		streamId, created, err := ensureInfrastructureIsInitialized(value, uint32(startingStreamId+index))
		if created {
			streamIdent, _ := iggcon.NewIdentifier(streamId)
			b.Cleanup(func() {
				err := value.DeleteStream(context.Background(), streamIdent)
				if err != nil {
					b.Errorf("Error while deleting stream %d, %v", streamId, err)
				}
			})
		}
		if err != nil {
			b.Fatal(err)
		}

		streamIds[index] = streamId
	}

	resultChannel := make(chan struct {
		avgLatency    float64
		avgThroughput float64
		err           error
	}, producerCount)

	wg := sync.WaitGroup{}
	for i, id := range streamIds {
		wg.Add(1)
		go func(i int, id uint32) {
			defer wg.Done()
			avgLatency, avgThroughput, err := SendMessage(clients[i], id, i, messagesCount, messagesBatch, messageSize)

			resultChannel <- struct {
				avgLatency    float64
				avgThroughput float64
				err           error
			}{avgLatency, avgThroughput, err}
		}(i, id)
	}

	wg.Wait()
	close(resultChannel)

	aggregateThroughput := 0.0
	for result := range resultChannel {
		if result.err != nil {
			b.Fatal(result.err)
		}
		aggregateThroughput += result.avgThroughput
	}
	// Print the final results
	fmt.Printf("Summarized Average Throughput: %.2f MB/s\n", aggregateThroughput)
}

func ensureInfrastructureIsInitialized(cli iggcon.Client, streamId uint32) (uint32, bool, error) {
	streamIdent, _ := iggcon.NewIdentifier(streamId)
	stream, streamErr := cli.GetStream(context.Background(), streamIdent)
	if streamErr != nil {
		return 0, false, streamErr
	}
	created := false
	if stream == nil {
		stream, streamErr = cli.CreateStream(context.Background(), "benchmark"+fmt.Sprint(streamId), nil)
		if streamErr != nil {
			return 0, false, streamErr
		}
		created = true
	}

	streamIdentifier, _ := iggcon.NewIdentifier(stream.Id)
	topicIdentifier, _ := iggcon.NewIdentifier(topicName)
	topic, topicErr := cli.GetTopic(context.Background(), streamIdentifier, topicIdentifier)
	if topicErr != nil {
		return stream.Id, created, topicErr
	}
	if topic == nil {
		partitions := uint32(1)
		compression := iggcon.CompressionAlgorithmNone
		expiry := iggcon.IggyExpiryServerDefault
		_, topicErr = cli.CreateTopic(
			context.Background(),
			streamIdentifier,
			topicName,
			&iggcon.TopicOptions{
				PartitionsCount:      &partitions,
				CompressionAlgorithm: &compression,
				MessageExpiry:        &expiry,
			},
		)

		if topicErr != nil {
			return stream.Id, created, topicErr
		}
	}
	return stream.Id, created, nil
}

// CreateMessages creates messages with random payloads.
func CreateMessages(messagesCount, messageSize int) []iggcon.IggyMessage {
	messages := make([]iggcon.IggyMessage, messagesCount)
	for i := 0; i < messagesCount; i++ {
		payload := make([]byte, messageSize)
		for j := 0; j < messageSize; j++ {
			payload[j] = byte(rand.Intn(26) + 97)
		}
		id, _ := uuid.NewUUID()

		var err error
		messages[i], err = iggcon.NewIggyMessage(payload, iggcon.WithID(id))
		if err != nil {
			panic(err)
		}
	}
	return messages
}

// SendMessage performs the message sending operation.
func SendMessage(cli iggcon.Client, streamId uint32, producerNumber, messagesCount, messagesBatch, messageSize int) (avgLatency float64, avgThroughput float64, err error) {
	totalMessages := messagesBatch * messagesCount
	totalMessagesBytes := int64(totalMessages * messageSize)
	fmt.Printf("Executing Send Messages command for producer %d, messages count %d, with size %d bytes\n", producerNumber, totalMessages, totalMessagesBytes)

	streamIdent, _ := iggcon.NewIdentifier(streamId)
	messages := CreateMessages(messagesCount, messageSize)
	latencies := make([]time.Duration, 0)

	topicIdentifier, err := iggcon.NewIdentifier(topicName)
	if err != nil {
		return 0, 0, err
	}

	for i := 0; i < messagesBatch; i++ {
		startTime := time.Now()
		_, err = cli.SendMessages(
			context.Background(),
			streamIdent,
			topicIdentifier,
			iggcon.PartitionId(0),
			messages,
		)
		if err != nil {
			return 0, 0, err
		}
		elapsedTime := time.Since(startTime)
		latencies = append(latencies, elapsedTime)
	}

	totalLatencies := time.Duration(0)
	for _, latency := range latencies {
		totalLatencies += latency
	}
	avgLatency = float64(totalLatencies.Nanoseconds()) / float64(time.Millisecond) / float64(len(latencies))
	duration := totalLatencies.Seconds()
	avgThroughput = float64(totalMessagesBytes) / duration / 1024 / 1024
	fmt.Printf("Total message bytes: %d, average latency: %.2f ms.\n", totalMessagesBytes, avgLatency)
	fmt.Printf("Producer number: %d send Messages: %d in %d batches, with average throughput %.2f MB/s\n", producerNumber, messagesCount, messagesBatch, avgThroughput)

	return avgLatency, avgThroughput, nil
}
