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
	"math"
	"testing"

	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pinnedClusterIdentity is the reply the Rust encoder pins in
// core/binary_protocol/src/responses/system/get_cluster_identity.rs: name
// "c", geo origin "dc" and cluster uid 0x0102.
func pinnedClusterIdentity() []byte {
	pinned := []byte{1, 0, 0, 0, 'c', 2, 0, 0, 0, 'd', 'c', 1, 2, 1}
	return append(pinned, make([]byte, 14)...)
}

func TestClusterIdentity_DecodesAndEncodesThePinnedReply(t *testing.T) {
	geoOrigin := "dc"
	want := ClusterIdentity{Name: "c", GeoOrigin: &geoOrigin, ClusterUID: &Unsigned128{Low: 0x0102}}

	var got ClusterIdentity
	require.NoError(t, got.UnmarshalBinary(pinnedClusterIdentity()))
	assert.Equal(t, want, got)
	assert.Equal(t, "00000000000000000000000000000102", got.ClusterUID.String())

	encoded, err := want.MarshalBinary()
	require.NoError(t, err)
	assert.Equal(t, pinnedClusterIdentity(), encoded)
	assert.Len(t, encoded, want.BufferSize())
}

func TestClusterIdentity_RoundTripsEveryField(t *testing.T) {
	geoOrigin := "dc-a"
	for _, identity := range []ClusterIdentity{
		{Name: "iggy-cluster", GeoOrigin: &geoOrigin, ClusterUID: &Unsigned128{High: math.MaxUint64, Low: math.MaxUint64 - 2}},
		{Name: "iggy-cluster", GeoOrigin: &geoOrigin, ClusterUID: &Unsigned128{}},
		{Name: "iggy-cluster", GeoOrigin: &geoOrigin},
		{Name: "iggy-cluster", ClusterUID: &Unsigned128{High: 7}},
		{},
	} {
		encoded, err := identity.MarshalBinary()
		require.NoError(t, err)
		require.Len(t, encoded, identity.BufferSize())

		var decoded ClusterIdentity
		require.NoError(t, decoded.UnmarshalBinary(encoded))
		assert.Equal(t, identity, decoded)
	}
}

func TestClusterIdentity_RendersTheUIDAs32LowercaseHexCharacters(t *testing.T) {
	encoded, err := (&ClusterIdentity{ClusterUID: &Unsigned128{High: math.MaxUint64, Low: math.MaxUint64 - 2}}).MarshalBinary()
	require.NoError(t, err)

	var decoded ClusterIdentity
	require.NoError(t, decoded.UnmarshalBinary(encoded))
	require.NotNil(t, decoded.ClusterUID)
	assert.Equal(t, "fffffffffffffffffffffffffffffffd", decoded.ClusterUID.String())
}

func TestClusterIdentity_DecodesAClearMarkerAndAnEmptyOriginAsNone(t *testing.T) {
	reply := pinnedClusterIdentity()
	marker := len(reply) - 17
	reply[marker] = 0
	clear(reply[marker+1:])

	var withoutUID ClusterIdentity
	require.NoError(t, withoutUID.UnmarshalBinary(reply))
	assert.Nil(t, withoutUID.ClusterUID)
	require.NotNil(t, withoutUID.GeoOrigin)
	assert.Equal(t, "dc", *withoutUID.GeoOrigin)

	// The uid stays on the wire under a clear marker, so its bytes are not a uid.
	reply[marker+1] = 9
	require.NoError(t, withoutUID.UnmarshalBinary(reply))
	assert.Nil(t, withoutUID.ClusterUID)

	withoutOrigin := []byte{1, 0, 0, 0, 'c', 0, 0, 0, 0, 1, 2, 1}
	withoutOrigin = append(withoutOrigin, make([]byte, 14)...)
	var decoded ClusterIdentity
	require.NoError(t, decoded.UnmarshalBinary(withoutOrigin))
	assert.Equal(t, "c", decoded.Name)
	assert.Nil(t, decoded.GeoOrigin)
	assert.Equal(t, &Unsigned128{Low: 0x0102}, decoded.ClusterUID)
}

func TestClusterIdentity_RefusesAnUnknownUIDMarker(t *testing.T) {
	reply := pinnedClusterIdentity()
	reply[len(reply)-17] = 2

	decoded := ClusterIdentity{Name: "kept"}
	require.ErrorIs(t, decoded.UnmarshalBinary(reply), ierror.ErrInvalidFormat)
	assert.Equal(t, ClusterIdentity{Name: "kept"}, decoded, "a refused reply leaves the value as it was")
}

func TestClusterIdentity_RefusesEveryTruncation(t *testing.T) {
	reply := pinnedClusterIdentity()
	for end := range len(reply) {
		var decoded ClusterIdentity
		assert.ErrorIs(t, decoded.UnmarshalBinary(reply[:end]), ierror.ErrInvalidFormat, "truncation at byte %d", end)
	}
}

func TestClusterIdentity_RefusesOversizedLengthsAndTextThatIsNotUTF8(t *testing.T) {
	oversizedName := pinnedClusterIdentity()
	copy(oversizedName, []byte{0xFF, 0xFF, 0xFF, 0xFF})
	oversizedOrigin := pinnedClusterIdentity()
	copy(oversizedOrigin[5:], []byte{0xFF, 0xFF, 0xFF, 0xFF})
	nameNotUTF8 := pinnedClusterIdentity()
	nameNotUTF8[4] = 0xFF
	originNotUTF8 := pinnedClusterIdentity()
	originNotUTF8[9] = 0xFF

	for name, reply := range map[string][]byte{
		"oversized name":   oversizedName,
		"oversized origin": oversizedOrigin,
		"name not UTF-8":   nameNotUTF8,
		"origin not UTF-8": originNotUTF8,
	} {
		t.Run(name, func(t *testing.T) {
			var decoded ClusterIdentity
			assert.ErrorIs(t, decoded.UnmarshalBinary(reply), ierror.ErrInvalidFormat)
		})
	}
}
