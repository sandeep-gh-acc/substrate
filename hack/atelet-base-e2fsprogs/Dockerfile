# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Minimal glibc + e2fsprogs + ca-certificates base image for atelet when using
# host overlayfs over sparse loop-ext4 upper images (OverlayVolumeSource).
#
# Build and push to your container registry, then set baseImageOverrides for
# go.ate.dev/substrate/cmd/atelet in .ko.yaml:
#   docker build --platform linux/amd64 -t <REPO>/atelet-base-e2fsprogs:v1 hack/atelet-base-e2fsprogs
#   docker push <REPO>/atelet-base-e2fsprogs:v1
FROM debian:13-slim
RUN apt-get update && \
    apt-get install -y --no-install-recommends e2fsprogs ca-certificates && \
    rm -rf /var/lib/apt/lists/*
