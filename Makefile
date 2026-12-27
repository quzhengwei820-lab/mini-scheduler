PACKAGES := ./godel/... ./godel-rescheduler/...

.PHONY: test race vet build demo demo-fragments

test:
	go test $(PACKAGES)

race:
	go test -race $(PACKAGES)

vet:
	go vet $(PACKAGES)

build:
	go build $(PACKAGES)

demo:
	go run ./godel/cmd/godel-aio --demo
	go run ./godel-rescheduler/cmd/godel-rescheduler --demo

demo-fragments:
	go run ./godel/cmd/godel-aio --demo
	go run ./godel-rescheduler/cmd/godel-rescheduler --demo --policy=TopologyBinPacking
	go run ./godel-rescheduler/cmd/godel-rescheduler --demo --policy=TopologyBinPacking --gang-cards=8 --gang-pod-cards=4
	go run ./godel-rescheduler/cmd/godel-rescheduler --demo --policy=GPUBinPacking
	go run ./godel-rescheduler/cmd/godel-rescheduler --demo --policy=EGPUBinPacking
