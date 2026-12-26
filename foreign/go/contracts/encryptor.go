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
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"

	ierror "github.com/apache/iggy/foreign/go/errors"
)

const (
	aes256KeySize   = 32
	aesGcmNonceSize = 12
	aesGcmTagSize   = 16

	// Aes256GcmOverhead is how many bytes longer than its input the output of
	// Aes256GcmEncryptor.Encrypt is.
	Aes256GcmOverhead = aesGcmNonceSize + aesGcmTagSize
)

// Encryptor is a symmetric cipher for message payloads and user headers. A
// client calls a custom one from one goroutine at a time and copies each
// result, so it can reuse its output buffer in the next call. One that several
// clients share must be safe for concurrent use and must not reuse its buffer.
type Encryptor interface {
	// Encrypt encrypts data under a new random nonce. The output starts with
	// the nonce and holds the authentication tag. It fails with
	// ierror.ErrCannotEncryptData when the cipher fails.
	Encrypt(data []byte) ([]byte, error)

	// Decrypt decrypts the output of Encrypt and checks its tag. It fails with
	// ierror.ErrCannotDecryptData for data shorter than a nonce and a tag,
	// made with another key, or changed after encryption.
	Decrypt(data []byte) ([]byte, error)
}

// Aes256GcmEncryptor is AES-256-GCM. The output is the 12-byte nonce, then
// the ciphertext with its 16-byte tag, as the Rust SDK writes it, so each
// SDK reads what the other one encrypts with the same key. Create it with
// NewAes256GcmEncryptor: the zero value has no key, so it fails each call.
type Aes256GcmEncryptor struct {
	aead cipher.AEAD
}

// NewAes256GcmEncryptor creates the cipher from a raw key. It fails with
// ierror.ErrInvalidEncryptionKey for a key that is not 32 bytes.
func NewAes256GcmEncryptor(key []byte) (*Aes256GcmEncryptor, error) {
	if len(key) != aes256KeySize {
		return nil, ierror.ErrInvalidEncryptionKey
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ierror.ErrInvalidEncryptionKey
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, ierror.ErrInvalidEncryptionKey
	}
	return &Aes256GcmEncryptor{aead: aead}, nil
}

// NewAes256GcmEncryptorFromBase64 creates the cipher from a key in standard
// base64. It fails with ierror.ErrInvalidFormat for text that is not base64,
// and with ierror.ErrInvalidEncryptionKey for a key that is not 32 bytes.
func NewAes256GcmEncryptorFromBase64(key string) (*Aes256GcmEncryptor, error) {
	raw, err := base64.StdEncoding.DecodeString(key)
	if err != nil {
		return nil, ierror.ErrInvalidFormat
	}
	return NewAes256GcmEncryptor(raw)
}

func (e *Aes256GcmEncryptor) Encrypt(data []byte) ([]byte, error) {
	if e == nil || e.aead == nil {
		return nil, ierror.ErrCannotEncryptData
	}
	nonce := make([]byte, aesGcmNonceSize, aesGcmNonceSize+len(data)+aesGcmTagSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, ierror.ErrCannotEncryptData
	}
	return e.aead.Seal(nonce, nonce, data, nil), nil
}

func (e *Aes256GcmEncryptor) Decrypt(data []byte) ([]byte, error) {
	if e == nil || e.aead == nil || len(data) < Aes256GcmOverhead {
		return nil, ierror.ErrCannotDecryptData
	}
	nonce, ciphertext := data[:aesGcmNonceSize], data[aesGcmNonceSize:]
	plaintext, err := e.aead.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, ierror.ErrCannotDecryptData
	}
	return plaintext, nil
}
