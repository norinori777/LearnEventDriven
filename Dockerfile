FROM node:24-bookworm-slim

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --omit=dev

ARG SERVICE_DIR
COPY ${SERVICE_DIR}/ ./

CMD ["node", "index.js"]
