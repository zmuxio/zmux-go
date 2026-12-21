// Package admit holds what a server uses to judge a carrier before any
// zmux handshake, and what a client presents for that judgment:
// ClassifyFirstBytes and FirstRecordIsLane tell zmux first records from
// other content in a carrier's first bytes, PrefixAuth is a credential of
// ticket presentations with its verifier (PrefixAuthVerifier, an
// admission decision backed by a shared PrefixStore), and ReplayFilter accepts each nonce or token once
// within a window. An Admission on a zmux.Listener and a transform's
// zmux.ListenerConfig.WrapPipe build on them.
//
// Present the credential at carrier setup. Use DialOptions.Credential for
// a dial, SessionTarget.Credential for controller-managed attempts or
// ChangeRequest.Credential for manual changes. For an already open byte
// pipe use zmux.PresentPipe before zmux.Start. Start does not present it again.
//
// A verifier that accepts single-use tickets needs one redemption authority
// across all entrances that accept those tickets. Bind presentations to TLS
// only when the verifier sees the same TLS connection as the presenter.
package admit
