# syntax=docker/dockerfile:1
# 从本仓库源码构建（上下文 = 含 chat/ 与 webapp/ 的目录）。构建失败即报错，绝不回退到官方镜像。
FROM golang:1.26.10-alpine AS server
WORKDIR /src
COPY chat/go.mod chat/go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY chat/ ./
ARG BUILD_ID=dev
ARG GO_TAGS=mysql
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOFLAGS=-p=2 go build -trimpath -tags "${GO_TAGS}" -ldflags "-s -w -X main.buildstamp=${BUILD_ID}" -o /out/tinode ./server && \
    CGO_ENABLED=0 GOFLAGS=-p=2 go build -trimpath -tags "${GO_TAGS}" -ldflags "-s -w" -o /out/init-db ./tinode-db

FROM node:24-alpine AS web
WORKDIR /src
COPY webapp/ ./
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund
RUN rm -rf umd css/base.min.css && mkdir -p umd && npm run vers && npm run build:css && npm run extract && npm run build:i18n && npm run build:prod

FROM alpine:3.24
RUN apk add --no-cache ca-certificates && adduser -D -u 1000 tinode
WORKDIR /opt/tinode
COPY --from=server /out/ ./
COPY --from=server /src/server/templ ./templ
COPY --from=server /src/tinode-db/data.json /src/tinode-db/*.jpg ./sample/
COPY --from=web /src/index.html /src/manifest.json /src/service-worker.js /src/version.js /src/firebase-init.js ./static/
COPY --from=web /src/umd ./static/umd
COPY --from=web /src/css ./static/css
COPY --from=web /src/img ./static/img
COPY --from=web /src/audio ./static/audio
ARG BUILD_ID=dev
# version.js 是后台脚本的缓存名：每次构建都不同，浏览器才会丢弃旧的网页代码。
RUN sed -i "s/PACKAGE_VERSION = \"[^\"]*/&+$BUILD_ID/" static/version.js && grep -qF "+$BUILD_ID\"" static/version.js && \
    echo "$BUILD_ID" > static/build-id.txt && chmod -R a+rX . && mkdir -p /data/uploads && chown -R tinode /data
USER tinode
EXPOSE 6060
ENTRYPOINT ["./tinode"]
CMD ["--config=/etc/tinode/tinode.conf", "--static_data=/opt/tinode/static"]
