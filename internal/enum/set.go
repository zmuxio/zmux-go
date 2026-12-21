// Package enum formats bit sets shared by public packages.
package enum

func Set(x uint64, names []string) string {
	var s string
	for i := 0; x != 0; i, x = i+1, x>>1 {
		if x&1 == 0 {
			continue
		}
		if i >= len(names) || names[i] == "" {
			return ""
		}
		if s != "" {
			s += "|"
		}
		s += names[i]
	}
	return s
}
