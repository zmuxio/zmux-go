// String methods of the enumerations hosts log or display.

package zmux

import "strconv"

// String returns the name of x, or AdmissionStage(n) for a value without one.
func (x AdmissionStage) String() string {
	switch x {
	case StageCarrier:
		return "carrier"
	case StageHead:
		return "head"
	}
	return "AdmissionStage(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or AdmissionVerdict(n) for a value without one.
func (x AdmissionVerdict) String() string {
	switch x {
	case VerdictAccept:
		return "accept"
	case VerdictFallback:
		return "fallback"
	case VerdictStall:
		return "stall"
	case VerdictClose:
		return "close"
	case VerdictMore:
		return "more"
	case VerdictDefer:
		return "defer"
	case VerdictTakeover:
		return "takeover"
	case verdictFailed:
		return "failed"
	}
	return "AdmissionVerdict(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or CacheOutcome(n) for a value without one.
func (x CacheOutcome) String() string {
	switch x {
	case CacheUsable:
		return "usable"
	case CacheFailed:
		return "failed"
	case CacheRejected:
		return "rejected"
	case CacheSurvived:
		return "survived"
	case CacheShortDrop:
		return "short_drop"
	case CacheLateDrop:
		return "late_drop"
	case CacheLifetime:
		return "lifetime"
	case CachePerformance:
		return "performance"
	case CacheRecovered:
		return "recovered"
	}
	return "CacheOutcome(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or ChoicePolicy(n) for a value without one.
func (x ChoicePolicy) String() string {
	switch x {
	case ChoiceStatic:
		return "static"
	case ChoiceD160:
		return "d160"
	}
	return "ChoicePolicy(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or CooldownProfile(n) for a value without one.
func (x CooldownProfile) String() string {
	switch x {
	case CooldownDefault:
		return "default"
	case CooldownShortDropResilient:
		return "short_drop_resilient"
	}
	return "CooldownProfile(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or DatagramCarrierMode(n) for a value without one.
func (x DatagramCarrierMode) String() string {
	switch x {
	case DatagramPreferNative:
		return "prefer_native"
	case DatagramRequireNative:
		return "require_native"
	}
	if s := setString(uint64(x), []string{0: "prefer_native", 1: "require_native"}); s != "" {
		return s
	}
	return "DatagramCarrierMode(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or DatagramCopyMode(n) for a value without one.
func (x DatagramCopyMode) String() string {
	switch x {
	case DatagramSingle:
		return "single"
	case DatagramDuplicate:
		return "duplicate"
	case DatagramAdaptive:
		return "adaptive"
	}
	return "DatagramCopyMode(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or Direction(n) for a value without one.
func (x Direction) String() string {
	switch x {
	case DirectionBidirectional:
		return "bidirectional"
	case DirectionSendOnly:
		return "send_only"
	case DirectionReceiveOnly:
		return "receive_only"
	}
	return "Direction(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or Framing(n) for a value without one.
func (x Framing) String() string {
	switch x {
	case FramingByteStream:
		return "byte_stream"
	case FramingRecords:
		return "records"
	}
	return "Framing(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or HoldSource(n) for a value without one.
func (x HoldSource) String() string {
	switch x {
	case HoldLocal:
		return "local"
	case HoldPeer:
		return "peer"
	}
	if s := setString(uint64(x), []string{0: "local", 1: "peer"}); s != "" {
		return s
	}
	return "HoldSource(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or JoinVerdict(n) for a value without one.
func (x JoinVerdict) String() string {
	switch x {
	case JoinDeny:
		return "deny"
	case JoinPermit:
		return "permit"
	}
	return "JoinVerdict(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or OpenStage(n) for a value without one.
func (x OpenStage) String() string {
	switch x {
	case OpenBootstrap:
		return "bootstrap"
	case OpenJoin:
		return "join"
	}
	if s := setString(uint64(x), []string{0: "bootstrap", 1: "join"}); s != "" {
		return s
	}
	return "OpenStage(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or PipePathQualityReason(n) for a value without one.
func (x PipePathQualityReason) String() string {
	switch x {
	case PipePathQualityUnknown:
		return "unknown"
	case PipePathQualityHealthySibling:
		return "healthy_sibling"
	case PipePathQualityLocalStall:
		return "local_stall"
	case PipePathQualityShared:
		return "shared"
	case PipePathQualityRestored:
		return "restored"
	}
	return "PipePathQualityReason(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or QualitySource(n) for a value without one.
func (x QualitySource) String() string {
	switch x {
	case QualityLocal:
		return "local"
	case QualityPeer:
		return "peer"
	}
	return "QualitySource(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or RejectAction(n) for a value without one.
func (x RejectAction) String() string {
	switch x {
	case RejectClose:
		return "close"
	case RejectStall:
		return "stall"
	}
	return "RejectAction(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or Role(n) for a value without one.
func (x Role) String() string {
	switch x {
	case RoleClient:
		return "client"
	case RoleServer:
		return "server"
	case RoleAuto:
		return "auto"
	}
	return "Role(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or SpliceAction(n) for a value without one.
func (x SpliceAction) String() string {
	switch x {
	case SpliceForward:
		return "forward"
	case SpliceDrop:
		return "drop"
	case SpliceResetByHook:
		return "reset_by_hook"
	}
	return "SpliceAction(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or SpliceMirrorPhase(n) for a value without one.
func (x SpliceMirrorPhase) String() string {
	switch x {
	case SpliceMirrorInput:
		return "input"
	case SpliceMirrorOutput:
		return "output"
	case SpliceMirrorDrop:
		return "drop"
	}
	if s := setString(uint64(x), []string{0: "input", 1: "output", 2: "drop"}); s != "" {
		return s
	}
	return "SpliceMirrorPhase(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or SpliceOrigin(n) for a value without one.
func (x SpliceOrigin) String() string {
	switch x {
	case SpliceReceived:
		return "received"
	case SpliceInjected:
		return "injected"
	}
	return "SpliceOrigin(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or SpliceUnitKind(n) for a value without one.
func (x SpliceUnitKind) String() string {
	switch x {
	case SpliceStream:
		return "stream"
	case SpliceCapsule:
		return "capsule"
	case SpliceDatagram:
		return "datagram"
	}
	return "SpliceUnitKind(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or StreamErrorKind(n) for a value without one.
func (x StreamErrorKind) String() string {
	switch x {
	case StreamErrorReset:
		return "reset"
	case StreamErrorStopped:
		return "stopped"
	}
	if s := setString(uint64(x), []string{0: "reset", 1: "stopped"}); s != "" {
		return s
	}
	return "StreamErrorKind(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or Switch(n) for a value without one.
func (x Switch) String() string {
	switch x {
	case SwitchOn:
		return "on"
	case SwitchOff:
		return "off"
	}
	return "Switch(" + strconv.FormatInt(int64(x), 10) + ")"
}

// setString names the set bits of x by names (index: bit), joined with "|";
// "" when a set bit has no name.
func setString(x uint64, names []string) string {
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
