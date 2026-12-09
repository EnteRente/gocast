package main

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBackfillAudioFlags(t *testing.T) {
	require.ErrorIs(t, backfillAudio([]string{"-help"}), flag.ErrHelp)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-apply", "-course", "0"}, "positive course ID"},
		{[]string{"-apply", "-stream", "-1"}, "positive stream ID"},
		{[]string{"-course", "typo"}, "positive course ID"},
		{[]string{"-apply", "42"}, "expected flags only"},
		{[]string{"-wait", "0s"}, "positive -wait"},
		{[]string{"-apply", "-retry-pending", "old"}, "requires -stream and -apply"},
		{[]string{"-stream", "7", "-retry-pending", "old"}, "requires -stream and -apply"},
	} {
		require.ErrorContains(t, backfillAudio(tc.args), tc.want)
	}
}
