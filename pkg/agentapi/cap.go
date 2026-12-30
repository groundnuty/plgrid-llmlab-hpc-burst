package agentapi

import (
	"errors"
	"fmt"
	"math/bits"
	"strings"
)

// The cap of an engine with a share (HBEP-259, phase 1, The cap). The rule lives here, beside Launch.ShareBytes and
// GPU.MemoryMiB, so the agent that injects the cap and the lifecycle controller that verifies the engine's reported cap
// against it apply one function. Moved unchanged from the agent's shared.go (HBEP-259 PR E).

// maxDeviceMiB bounds the device memory the cap divides by, so that its bytes fit an int64 with room: a reading
// above it is no GPU's.
const maxDeviceMiB = 1 << 40

// GPUMemoryUtilization returns the cap of an engine whose share of a device of deviceMiB MiB is shareBytes bytes:
// shareBytes ÷ (deviceMiB × 2^20), rounded down to four decimals (HBEP-259, phase 1, The cap), written with no
// trailing zero ("0.5", "0.375", "1"). It is computed in integers, exactly. A cap that rounds to 0, or is above 1
// (a share larger than the device), is refused: vLLM takes a budget above 0 and at most 1.
func GPUMemoryUtilization(shareBytes, deviceMiB int64) (string, error) {
	switch {
	case shareBytes <= 0:
		return "", fmt.Errorf("the share %d bytes is not positive", shareBytes)
	case deviceMiB <= 0:
		return "", errors.New("the agent registered no memory for the device")
	case deviceMiB > maxDeviceMiB:
		return "", fmt.Errorf("the device's registered memory %d MiB is no GPU's", deviceMiB)
	}
	total := uint64(deviceMiB) << 20
	if uint64(shareBytes) > total {
		return "", fmt.Errorf("the share %d bytes is more than the device's registered %d MiB", shareBytes, deviceMiB)
	}
	// floor(share × 10000 ÷ total), in 128 bits: share ≤ total, so the quotient is at most 10000 and fits.
	hi, lo := bits.Mul64(uint64(shareBytes), 10000)
	q, _ := bits.Div64(hi, lo, total)
	if q == 0 {
		return "", fmt.Errorf("the share %d bytes of the device's registered %d MiB rounds down to a cap of 0", shareBytes, deviceMiB)
	}
	if q == 10000 {
		return "1", nil
	}
	return "0." + strings.TrimRight(fmt.Sprintf("%04d", q), "0"), nil
}
