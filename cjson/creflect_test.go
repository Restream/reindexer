package cjson

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSetFloatVectorCopiesData(t *testing.T) {
	var dst []float32
	v := reflect.ValueOf(&dst).Elem()
	setFloatVector(v, nil)
	require.Equal(t, []float32{}, dst)

	src := []float32{1, 2}
	setFloatVector(v, src)
	src[0] = 9
	require.Equal(t, []float32{1, 2}, dst)

	prev := []float32{3, 4, 5}
	dst = prev[:1]
	setFloatVector(v, src)
	require.Equal(t, []float32{3, 4, 5}, prev)
	prev[0] = 8
	require.Equal(t, []float32{3, 9, 2}, dst)
}
