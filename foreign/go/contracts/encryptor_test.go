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
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"testing"

	ierror "github.com/apache/iggy/foreign/go/errors"
)

// sequentialKey is the key 0x00, 0x01, ..., 0x1f.
func sequentialKey() []byte {
	key := make([]byte, aes256KeySize)
	for i := range key {
		key[i] = byte(i)
	}
	return key
}

func newTestEncryptor(t *testing.T, key []byte) *Aes256GcmEncryptor {
	t.Helper()
	encryptor, err := NewAes256GcmEncryptor(key)
	if err != nil {
		t.Fatalf("NewAes256GcmEncryptor: %v", err)
	}
	return encryptor
}

func TestAes256GcmEncryptor_RoundTrip(t *testing.T) {
	encryptor := newTestEncryptor(t, sequentialKey())
	for _, plaintext := range [][]byte{nil, {}, []byte("Hello World!"), bytes.Repeat([]byte{0xab}, 4096)} {
		encrypted, err := encryptor.Encrypt(plaintext)
		if err != nil {
			t.Fatalf("Encrypt(%d bytes): %v", len(plaintext), err)
		}
		if len(encrypted) != Aes256GcmOverhead+len(plaintext) {
			t.Fatalf("Encrypt(%d bytes) wrote %d bytes, want the nonce, the ciphertext and the tag",
				len(plaintext), len(encrypted))
		}
		decrypted, err := encryptor.Decrypt(encrypted)
		if err != nil {
			t.Fatalf("Decrypt(%d bytes): %v", len(encrypted), err)
		}
		if !bytes.Equal(decrypted, plaintext) {
			t.Fatalf("Decrypt = %x, want %x", decrypted, plaintext)
		}
	}
}

func TestAes256GcmEncryptor_UsesANewNonceForEachCall(t *testing.T) {
	encryptor := newTestEncryptor(t, sequentialKey())
	first, err := encryptor.Encrypt([]byte("stream payload"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := encryptor.Encrypt([]byte("stream payload"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(first[:aesGcmNonceSize], second[:aesGcmNonceSize]) {
		t.Fatal("two calls used the same nonce")
	}
}

func TestAes256GcmEncryptor_RejectsAnotherKeyAndChangedData(t *testing.T) {
	encryptor := newTestEncryptor(t, sequentialKey())
	encrypted, err := encryptor.Encrypt([]byte("stream payload"))
	if err != nil {
		t.Fatal(err)
	}
	other := newTestEncryptor(t, bytes.Repeat([]byte{8}, aes256KeySize))
	if _, err := other.Decrypt(encrypted); !errors.Is(err, ierror.ErrCannotDecryptData) {
		t.Fatalf("Decrypt with another key: %v, want ErrCannotDecryptData", err)
	}
	for _, index := range []int{0, aesGcmNonceSize, len(encrypted) - 1} {
		changed := bytes.Clone(encrypted)
		changed[index] ^= 1
		if _, err := encryptor.Decrypt(changed); !errors.Is(err, ierror.ErrCannotDecryptData) {
			t.Fatalf("Decrypt with byte %d changed: %v, want ErrCannotDecryptData", index, err)
		}
	}
}

func TestAes256GcmEncryptor_RejectsDataShorterThanNonceAndTag(t *testing.T) {
	encryptor := newTestEncryptor(t, sequentialKey())
	for length := range Aes256GcmOverhead {
		if _, err := encryptor.Decrypt(bytes.Repeat([]byte{0xa5}, length)); !errors.Is(err, ierror.ErrCannotDecryptData) {
			t.Fatalf("Decrypt(%d bytes): %v, want ErrCannotDecryptData", length, err)
		}
	}
}

func TestNewAes256GcmEncryptor_RejectsKeysThatAreNot32Bytes(t *testing.T) {
	for _, length := range []int{0, 16, 24, 31, 33} {
		if _, err := NewAes256GcmEncryptor(make([]byte, length)); !errors.Is(err, ierror.ErrInvalidEncryptionKey) {
			t.Fatalf("NewAes256GcmEncryptor(%d bytes): %v, want ErrInvalidEncryptionKey", length, err)
		}
	}
}

func TestNewAes256GcmEncryptorFromBase64(t *testing.T) {
	encryptor, err := NewAes256GcmEncryptorFromBase64(base64.StdEncoding.EncodeToString(sequentialKey()))
	if err != nil {
		t.Fatalf("valid key: %v", err)
	}
	encrypted, err := newTestEncryptor(t, sequentialKey()).Encrypt([]byte("same key"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := encryptor.Decrypt(encrypted); err != nil {
		t.Fatalf("the base64 key is not the raw key: %v", err)
	}
	if _, err := NewAes256GcmEncryptorFromBase64("not base64!"); !errors.Is(err, ierror.ErrInvalidFormat) {
		t.Fatalf("invalid base64: %v, want ErrInvalidFormat", err)
	}
	if _, err := NewAes256GcmEncryptorFromBase64(base64.StdEncoding.EncodeToString(make([]byte, 16))); !errors.Is(err, ierror.ErrInvalidEncryptionKey) {
		t.Fatalf("16-byte key: %v, want ErrInvalidEncryptionKey", err)
	}
}

// The ciphertexts were written by Aes256GcmEncryptor of core/common with the
// key 0x00, 0x01, ..., 0x1f.
func TestAes256GcmEncryptor_DecryptsWhatTheRustSdkEncrypts(t *testing.T) {
	encryptor := newTestEncryptor(t, sequentialKey())
	tests := []struct {
		ciphertext string
		plaintext  string
	}{
		{
			ciphertext: "357c9eb3eb80026798424d681918ecdec61a46163686c08c8e606a2b424f65f533caa8f6c5562cf33771dfca7e9a36c358ca10acc8",
			plaintext:  "encrypted by the Rust SDK",
		},
		{
			ciphertext: "1bcff63a84dbf90955da7181ea66a72b65bbc4cd85f4d50f4496c96e",
			plaintext:  "",
		},
	}
	for _, test := range tests {
		ciphertext, err := hex.DecodeString(test.ciphertext)
		if err != nil {
			t.Fatal(err)
		}
		decrypted, err := encryptor.Decrypt(ciphertext)
		if err != nil {
			t.Fatalf("Decrypt(%q): %v", test.plaintext, err)
		}
		if string(decrypted) != test.plaintext {
			t.Fatalf("Decrypt = %q, want %q", decrypted, test.plaintext)
		}
	}
}

func TestAes256GcmEncryptorWithoutAKeyFailsEachCall(t *testing.T) {
	for _, encryptor := range []*Aes256GcmEncryptor{nil, {}} {
		if _, err := encryptor.Encrypt([]byte("payload")); !errors.Is(err, ierror.ErrCannotEncryptData) {
			t.Fatalf("Encrypt: %v, want ErrCannotEncryptData", err)
		}
		if _, err := encryptor.Decrypt(make([]byte, 64)); !errors.Is(err, ierror.ErrCannotDecryptData) {
			t.Fatalf("Decrypt: %v, want ErrCannotDecryptData", err)
		}
	}
}
