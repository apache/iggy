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
	"encoding/binary"
	"fmt"
	"unicode/utf8"

	ierror "github.com/apache/iggy/foreign/go/errors"
)

// clusterIdentityFixedSize is both length prefixes, the uid marker and the uid.
const clusterIdentityFixedSize = 4 + 4 + 1 + 16

// ClusterIdentity is what tells one cluster apart from every other one, as
// any of its nodes reports it.
//
// A caller that was given an address and a name checks them against this
// answer before it trusts the cluster behind the address: GeoOrigin is the
// name an operator gave the cluster, and ClusterUID is the one value that two
// clusters with the same names cannot share.
type ClusterIdentity struct {
	// Name is the cluster name of the answering node.
	Name string
	// GeoOrigin is the geo origin of the answering node, nil when it sets
	// none.
	GeoOrigin *string
	// ClusterUID is the id of the cluster's metadata change log, the LogID of
	// MetadataChanges. Every node holds the same value, and it survives
	// restarts. It is nil until the first metadata operation of the cluster
	// committed. Its String is the 32 lowercase hex characters the HTTP API
	// uses.
	ClusterUID *Unsigned128
}

// BufferSize returns total serialized size.
func (i *ClusterIdentity) BufferSize() int {
	size := clusterIdentityFixedSize + len(i.Name)
	if i.GeoOrigin != nil {
		size += len(*i.GeoOrigin)
	}
	return size
}

// MarshalBinary implements encoding.BinaryMarshaler. It encodes
// [name_len:u32][name][geo_origin_len:u32][geo_origin][has_cluster_uid:u8]
// [cluster_uid:u128], little-endian. The uid is on the wire in both cases and
// zero without one, and an empty origin stands for none.
func (i *ClusterIdentity) MarshalBinary() ([]byte, error) {
	var geoOrigin string
	if i.GeoOrigin != nil {
		geoOrigin = *i.GeoOrigin
	}
	b := make([]byte, 0, i.BufferSize())
	b = binary.LittleEndian.AppendUint32(b, uint32(len(i.Name)))
	b = append(b, i.Name...)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(geoOrigin)))
	b = append(b, geoOrigin...)
	var clusterUID Unsigned128
	if i.ClusterUID != nil {
		b = append(b, 1)
		clusterUID = *i.ClusterUID
	} else {
		b = append(b, 0)
	}
	return appendUnsigned128(b, clusterUID), nil
}

// UnmarshalBinary implements encoding.BinaryUnmarshaler. A reply that ends
// early, a name or an origin that is not UTF-8 and a uid marker other than 0
// and 1 wrap ierror.ErrInvalidFormat. Bytes after the uid are ignored.
func (i *ClusterIdentity) UnmarshalBinary(data []byte) error {
	name, rest, err := readClusterIdentityText(data, "name")
	if err != nil {
		return err
	}
	geoOrigin, rest, err := readClusterIdentityText(rest, "geo origin")
	if err != nil {
		return err
	}
	if len(rest) < 1+16 {
		return fmt.Errorf("%w: a cluster identity ends before its uid", ierror.ErrInvalidFormat)
	}
	identity := ClusterIdentity{Name: name}
	if geoOrigin != "" {
		identity.GeoOrigin = &geoOrigin
	}
	switch marker := rest[0]; marker {
	case 0:
	case 1:
		clusterUID := readUnsigned128(rest[1:17])
		identity.ClusterUID = &clusterUID
	default:
		return fmt.Errorf("%w: the cluster uid marker is 0 or 1, got %d", ierror.ErrInvalidFormat, marker)
	}
	*i = identity
	return nil
}

// readClusterIdentityText reads one [len:u32][text] field and returns the
// bytes after it.
func readClusterIdentityText(data []byte, field string) (string, []byte, error) {
	if len(data) < 4 {
		return "", nil, fmt.Errorf("%w: a cluster identity ends before its %s", ierror.ErrInvalidFormat, field)
	}
	length := binary.LittleEndian.Uint32(data)
	data = data[4:]
	if uint64(length) > uint64(len(data)) {
		return "", nil, fmt.Errorf("%w: the %s of a cluster identity is %d bytes, %d remain",
			ierror.ErrInvalidFormat, field, length, len(data))
	}
	text := data[:length]
	if !utf8.Valid(text) {
		return "", nil, fmt.Errorf("%w: the %s of a cluster identity is not UTF-8", ierror.ErrInvalidFormat, field)
	}
	return string(text), data[length:], nil
}
