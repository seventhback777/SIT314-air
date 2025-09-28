FROM node:20-alpine
WORKDIR /app
COPY package*.json ./
RUN npm i --omit=dev
# 👇 很关键：给 TLS 装根证书，不然连不上 https/wss
RUN apk add --no-cache ca-certificates && update-ca-certificates
COPY services ./services
ARG SERVICE=ingest
ENV SERVICE=$SERVICE
CMD sh -lc "node services/$SERVICE/index.js"

