package kurrentdb

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// An ACL of several roles reads back as written: JSON gives an array of
// them as []interface{}, never []string.
func TestAnAclOfSeveralRolesReadsBack(t *testing.T) {
	var written Acl
	written.AddReadRoles("$admins", "ops")

	var meta StreamMetadata
	meta.SetAcl(written)

	props, err := meta.toMap()
	require.NoError(t, err)

	data, err := json.Marshal(props)
	require.NoError(t, err)

	props = nil
	require.NoError(t, json.Unmarshal(data, &props))

	read, err := streamMetadataFromMap(props)
	require.NoError(t, err)

	acl, ok := read.Acl().(Acl)
	require.True(t, ok, "an ACL")
	require.Equal(t, []string{"$admins", "ops"}, acl.ReadRoles())
}
