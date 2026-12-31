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

package iggcon

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"math/bits"

	ierror "github.com/apache/iggy/foreign/go/errors"
)

type JoinGrantSecret struct {
	bytes [32]byte
}

type JoinGrantVerifier [32]byte

func NewJoinGrantSecret() JoinGrantSecret {
	var secret JoinGrantSecret
	rand.Read(secret.bytes[:])
	return secret
}

func ParseJoinGrantSecret(text string) (JoinGrantSecret, error) {
	var secret JoinGrantSecret
	if len(text) != 64 {
		return JoinGrantSecret{}, ierror.ErrInvalidFormat
	}
	if _, err := hex.Decode(secret.bytes[:], []byte(text)); err != nil {
		return JoinGrantSecret{}, ierror.ErrInvalidFormat
	}
	return secret, nil
}

func ParseJoinGrantVerifier(text string) (JoinGrantVerifier, error) {
	var verifier JoinGrantVerifier
	if len(text) != 64 {
		return JoinGrantVerifier{}, ierror.ErrInvalidFormat
	}
	if _, err := hex.Decode(verifier[:], []byte(text)); err != nil {
		return JoinGrantVerifier{}, ierror.ErrInvalidFormat
	}
	return verifier, nil
}

func (secret JoinGrantSecret) ExposeHex() string    { return hex.EncodeToString(secret.bytes[:]) }
func (secret JoinGrantSecret) String() string       { return "JoinGrantSecret(<redacted>)" }
func (secret JoinGrantSecret) GoString() string     { return secret.String() }
func (verifier JoinGrantVerifier) String() string   { return "JoinGrantVerifier(<redacted>)" }
func (verifier JoinGrantVerifier) GoString() string { return verifier.String() }
func (verifier JoinGrantVerifier) Hex() string      { return hex.EncodeToString(verifier[:]) }

func (secret JoinGrantSecret) Verifier(clusterID Unsigned128) JoinGrantVerifier {
	return DeriveJoinGrantVerifier(clusterID, secret)
}

func DeriveJoinGrantVerifier(clusterID Unsigned128, secret JoinGrantSecret) JoinGrantVerifier {
	const context = "apache.iggy join grant v1"
	const deriveContext, deriveMaterial = 1 << 5, 1 << 6
	var block [64]byte
	copy(block[:], context)
	key := blake3SingleBlock(blake3IV, block, uint32(len(context)), deriveContext)
	clear(block[:])
	binary.LittleEndian.PutUint64(block[:], clusterID.Low)
	binary.LittleEndian.PutUint64(block[8:], clusterID.High)
	copy(block[16:], secret.bytes[:])
	words := blake3SingleBlock(key, block, 48, deriveMaterial)
	clear(block[:])
	var verifier JoinGrantVerifier
	for index, word := range words {
		binary.LittleEndian.PutUint32(verifier[index*4:], word)
	}
	return verifier
}

var blake3IV = [8]uint32{0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19}

func blake3SingleBlock(key [8]uint32, block [64]byte, size, mode uint32) [8]uint32 {
	const chunkStart, chunkEnd, root = 1, 2, 8
	var state, words [16]uint32
	copy(state[:], key[:])
	copy(state[8:12], blake3IV[:4])
	state[14], state[15] = size, mode|chunkStart|chunkEnd|root
	for index := range words {
		words[index] = binary.LittleEndian.Uint32(block[4*index:])
	}
	mix := func(a, b, c, d int, left, right uint32) {
		state[a] += state[b] + left
		state[d] = bits.RotateLeft32(state[d]^state[a], -16)
		state[c] += state[d]
		state[b] = bits.RotateLeft32(state[b]^state[c], -12)
		state[a] += state[b] + right
		state[d] = bits.RotateLeft32(state[d]^state[a], -8)
		state[c] += state[d]
		state[b] = bits.RotateLeft32(state[b]^state[c], -7)
	}
	for range 7 {
		for column := range 4 {
			mix(column, column+4, column+8, column+12, words[2*column], words[2*column+1])
		}
		for diagonal := range 4 {
			mix(diagonal, 4+(diagonal+1)%4, 8+(diagonal+2)%4, 12+(diagonal+3)%4, words[8+2*diagonal], words[9+2*diagonal])
		}
		previous := words
		for index, source := range [...]int{2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8} {
			words[index] = previous[source]
		}
	}
	var digest [8]uint32
	for index := range digest {
		digest[index] = state[index] ^ state[index+8]
	}
	return digest
}
