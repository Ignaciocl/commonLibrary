# AWS Emulator (Cognito, and any other AWS service tests); the auth TestMain runs these. It writes its CA and credentials to tmp/aws-emulator.
aws-emulator:
	docker build -t aws-emulator --build-arg ARCH=$$(uname -m | sed s/arm64/aarch64/) - < docker/aws-emulator.Dockerfile
	mkdir -p tmp/aws-emulator
	docker run -d --rm --name aws-emulator --user $$(id -u) -p 127.0.0.1:9297:9297 \
		-v $(CURDIR)/tmp/aws-emulator:/home/emulator/.aws/emulator aws-emulator -p 9297 -t off

aws-emulator-stop:
	docker rm -f aws-emulator

.PHONY: aws-emulator aws-emulator-stop
