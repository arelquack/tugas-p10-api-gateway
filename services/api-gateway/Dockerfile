FROM node:18-alpine AS builder

WORKDIR /app

# Copy all shared libraries
COPY libs /app/libs

# Build shared libraries in dependency order
WORKDIR /app/libs/common
RUN npm install
RUN npm run build

WORKDIR /app/libs/config
RUN npm install
RUN npm run build

WORKDIR /app/libs/kafka
RUN npm install
RUN npm run build

WORKDIR /app/libs/logger
RUN npm install
RUN npm run build

# Build service
WORKDIR /app/services/api-gateway
COPY services/api-gateway/package*.json ./
RUN npm install

COPY services/api-gateway/ ./
RUN npm run build

# Copy dist folders into service dist for runtime
RUN mkdir -p dist/libs && \
    cp -r /app/libs/kafka/dist dist/libs/kafka && \
    cp -r /app/libs/config/dist dist/libs/config && \
    cp -r /app/libs/common/dist dist/libs/common && \
    cp -r /app/libs/logger/dist dist/libs/logger

FROM node:18-alpine

WORKDIR /app/services/api-gateway

COPY services/api-gateway/package*.json ./
RUN npm install --omit=dev

COPY --from=builder /app/services/api-gateway/dist ./dist

# Create symlinks in node_modules to point to dist folders
RUN mkdir -p node_modules/@loan-microservices && \
    rm -rf node_modules/@loan-microservices/common && \
    rm -rf node_modules/@loan-microservices/config && \
    rm -rf node_modules/@loan-microservices/kafka && \
    rm -rf node_modules/@loan-microservices/logger && \
    ln -sf /app/services/api-gateway/dist/libs/common node_modules/@loan-microservices/common && \
    ln -sf /app/services/api-gateway/dist/libs/config node_modules/@loan-microservices/config && \
    ln -sf /app/services/api-gateway/dist/libs/kafka node_modules/@loan-microservices/kafka && \
    ln -sf /app/services/api-gateway/dist/libs/logger node_modules/@loan-microservices/logger

CMD ["node", "dist/main.js"]
HEALTHCHECK --interval=30s --timeout=10s --retries=3 --start-period=40s \
  CMD wget -qO- http://localhost:3000/health || exit 1
