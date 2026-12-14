package bundle

import (
	"fmt"
	"testing"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/shaping/machine"
)

// A bundle's policy gives a session the session_budget of the direction its
// role sends: a client up (23), a server down (29).
func TestBundlePolicyGivesTheDirectionOfTheRole(t *testing.T) {
	direction := func(ceiling int) string {
		return fmt.Sprintf(`{"max_added_delay":2000,"accounts":{"cover":{"scope":"direction","kind":"balance","ceiling":%d,"initial":%d}},`+
			`"charges":{"cover":[["cover"]]},"defaults":{"cover":"cover"}}`, ceiling, ceiling)
	}
	raw := `{"session_budget":{"up":` + direction(23) + `,"down":` + direction(29) + `},"kinds":{"default":[{}]}}`
	b, err := Parse([]byte(raw), ParseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := b.Policy(machine.Options{})
	for role, want := range map[zmux.Role]uint64{zmux.RoleClient: 23, zmux.RoleServer: 29} {
		draw := p.DirectionBudget(role)
		if draw == nil {
			t.Fatalf("role %v: no budget", role)
		}
		if got := draw(); got.Accounts["cover"].Initial != want || got.Validate() != nil {
			t.Errorf("role %v: budget %+v, want a cover balance of %d", role, got, want)
		}
	}
	if p.DirectionBudget(zmux.RoleAuto) != nil {
		t.Error("a budget without a role")
	}
}
