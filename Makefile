.PHONY: build check demo bench
build:
	go build -trimpath -o qw .
check:
	test -z "$$(gofmt -l *.go)"
	go vet ./...
	go test -race -count=1 ./...
	$(MAKE) demo
demo: build
	python3 lab.py
bench: build
	go test -run '^$$' -bench Replay -benchmem .
	python3 lab.py bench
