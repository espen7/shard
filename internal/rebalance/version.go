package rebalance

import (
	"cmp"
	"strconv"
	"strings"
)

// ExtractVersion parses numeric segments separated by '.' or '-' from a version string.
func ExtractVersion(version string) []int {
	fields := strings.FieldsFunc(version, func(r rune) bool {
		return r == '.' || r == '-'
	})
	parts := make([]int, 0, len(fields))
	for _, f := range fields {
		if n, err := strconv.Atoi(f); err == nil {
			parts = append(parts, n)
		}
	}
	return parts
}

// CompareVersion compares two parsed version slices lexicographically.
func CompareVersion(a, b []int) int {
	n := min(len(a), len(b))
	for i := range n {
		if c := cmp.Compare(a[i], b[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a), len(b))
}

func versionsEqual(a, b []int) bool {
	return CompareVersion(a, b) == 0
}
