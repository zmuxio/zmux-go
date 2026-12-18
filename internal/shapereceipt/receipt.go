// Package shapereceipt shares the opaque Establish receipt between the
// public shaping API and its accounting implementation.
package shapereceipt

// Charge is a comparable value. Its zero value records no payment.
type Charge struct{ data *Data }

// Data identifies every account in chain order, including unused tails.
// Paid is the part of the message paid by that account.
type Data struct {
	Name     string
	Accounts []Account
}

type Account struct {
	Name               string
	Paid               uint64
	Scope, Kind, Chain uint8
}

// Seal takes ownership of a completed receipt.
func Seal(d Data) Charge { return Charge{data: &d} }

// Open borrows the immutable receipt.
func Open(c Charge) *Data { return c.data }
