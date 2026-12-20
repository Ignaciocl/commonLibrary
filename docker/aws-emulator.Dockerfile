# Official AWS Emulator (github.com/aws/aws-emulator). AWS publishes no image,
# only this package; see `make aws-emulator`.
FROM public.ecr.aws/amazonlinux/amazonlinux:2023-minimal
ARG ARCH
ADD https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/latest/aws-emulator-${ARCH}.rpm /tmp/aws-emulator.rpm
RUN rpm -i /tmp/aws-emulator.rpm && rm /tmp/aws-emulator.rpm \
    && mkdir -p /home/emulator && chmod 777 /home/emulator
ENV HOME=/home/emulator EMULATOR_BIND_ADDRESS=0.0.0.0
ENTRYPOINT ["aws-emulator"]
