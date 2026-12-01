FROM node:24-bookworm-slim AS build

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci

COPY tsconfig.json ./
COPY services ./services
RUN npm run build

FROM node:24-bookworm-slim AS runtime

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --omit=dev

ARG SERVICE_DIR
ENV SERVICE_DIR=${SERVICE_DIR}
COPY --from=build /app/dist ./dist

CMD ["sh", "-c", "node dist/$SERVICE_DIR/index.js"]
