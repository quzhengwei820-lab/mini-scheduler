package api

// Resources uses millicores, MiB, whole GPUs, milliGPU, device memory units and Pod slots.
type Resources struct {
	MilliCPU  int64
	MemoryMiB int64
	GPU       int64
	MilliGPU  int64
	GPUMemory int64
	PodSlots  int64
}

// Valid reports whether all resource quantities are non-negative.
func (r Resources) Valid() bool {
	return r.MilliCPU >= 0 && r.MemoryMiB >= 0 && r.GPU >= 0 && r.MilliGPU >= 0 && r.GPUMemory >= 0 && r.PodSlots >= 0
}

// Fits reports whether each requested resource is within capacity.
func (r Resources) Fits(capacity Resources) bool {
	return r.MilliCPU <= capacity.MilliCPU && r.MemoryMiB <= capacity.MemoryMiB && r.GPU <= capacity.GPU && r.MilliGPU <= capacity.MilliGPU && r.GPUMemory <= capacity.GPUMemory && r.PodSlots <= capacity.PodSlots
}

// Add combines resource requests or allocations.
func (r Resources) Add(other Resources) Resources {
	return Resources{
		MilliCPU: r.MilliCPU + other.MilliCPU, MemoryMiB: r.MemoryMiB + other.MemoryMiB,
		MilliGPU: r.MilliGPU + other.MilliGPU, GPUMemory: r.GPUMemory + other.GPUMemory,
		GPU: r.GPU + other.GPU, PodSlots: r.PodSlots + other.PodSlots,
	}
}

// Sub returns the per-resource difference.
func (r Resources) Sub(other Resources) Resources {
	return Resources{
		MilliCPU: r.MilliCPU - other.MilliCPU, MemoryMiB: r.MemoryMiB - other.MemoryMiB,
		MilliGPU: r.MilliGPU - other.MilliGPU, GPUMemory: r.GPUMemory - other.GPUMemory,
		GPU: r.GPU - other.GPU, PodSlots: r.PodSlots - other.PodSlots,
	}
}

type Node struct {
	Name           string
	TopologyDomain string
	Cards          *CardSet // Immutable device snapshot, shared until a reservation is made.
	Capacity       Resources
	ObservedUsage  Resources // Bound Pod requests and outstanding binding reservations reported by the controller.
}

type Pod struct {
	ID       string
	Requests Resources
}

type Placement struct {
	Pod  string
	Node string
	Card string
}

type Gang struct {
	Tree      *GangGroup // Optional nested membership. Flat Gangs use MinMember directly.
	ID        string
	MinMember int
	Pods      []Pod // Unbound members eligible for this planning cycle.
}

type Status string

const (
	Pending   Status = "Pending"
	Scheduled Status = "Scheduled"
)

type Stats struct {
	SnapshotUpserts int
	SnapshotDeletes int
	FilterChecks    int
	PruneHits       int
	SearchSteps     int
}

type Result struct {
	Status       Status
	Reason       string
	AlreadyBound int
	Remaining    int
	Placements   []Placement
	Stats        Stats
}
