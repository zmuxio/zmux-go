package machine

import (
	"slices"

	"github.com/zmuxio/zmux-go/shaping"
)

// accountUse is how a machine uses an account it names.
type accountUse uint8

const (
	useRead    accountUse = 1 << iota // a condition reads it
	useRelease                        // release: a gated balance
	useCredit                         // credit: a balance
)

// names are the charges and accounts the machines of a candidate name, each
// once, in the order met. A plan, action or condition holds the place of
// its name plus one; a pipe resolves the places to the handles of the
// installed budget (shaper.Bind).
type names struct {
	charges  []string
	accounts []string
	uses     []accountUse // by account
}

func nameOf(x any, what string) (string, error) {
	s, ok := x.(string)
	if !ok || !shaping.ValidName(s) {
		return "", fail("type", "%s: not a name", what)
	}
	return s, nil
}

// charge returns the place of the charge named by x.
func (n *names) charge(x any) (int32, error) {
	s, err := nameOf(x, "charge")
	if err != nil {
		return 0, err
	}
	i := slices.Index(n.charges, s)
	if i < 0 {
		i = len(n.charges)
		n.charges = append(n.charges, s)
	}
	return int32(i + 1), nil
}

// account returns the place of the account named by x and notes its use.
func (n *names) account(x any, use accountUse) (int32, error) {
	s, err := nameOf(x, "account")
	if err != nil {
		return 0, err
	}
	i := slices.Index(n.accounts, s)
	if i < 0 {
		i = len(n.accounts)
		n.accounts = append(n.accounts, s)
		n.uses = append(n.uses, 0)
	}
	n.uses[i] |= use
	return int32(i + 1), nil
}

// resolve reports whether every name is in the installed budget as its use
// needs: release a gated balance, credit a balance. With true it has set
// the handles, by place, in charges and accounts when they are not nil.
func (n *names) resolve(in *shaping.Installed, charges []shaping.Charge, accounts []shaping.AccountRef) bool {
	for i, name := range n.accounts {
		ref, def, ok := in.Account(name)
		balance := def.Kind == shaping.KindBalance
		if !ok || n.uses[i]&useRelease != 0 && (!balance || !def.Gated) || n.uses[i]&useCredit != 0 && !balance {
			return false
		}
		if accounts != nil {
			accounts[i] = ref
		}
	}
	for i, name := range n.charges {
		c, ok := in.Charge(name)
		if !ok {
			return false
		}
		if charges != nil {
			charges[i] = c
		}
	}
	return true
}
