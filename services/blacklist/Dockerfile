FROM node:18-alpine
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
WORKDIR /app/services/blacklist
COPY services/blacklist/package*.json ./
RUN npm install

COPY services/blacklist/ ./
RUN npm run build

# Create symlinks in node_modules to point to dist folders
RUN mkdir -p node_modules/@loan-microservices && \
    rm -rf node_modules/@loan-microservices/common && \
    rm -rf node_modules/@loan-microservices/config && \
    rm -rf node_modules/@loan-microservices/kafka && \
    rm -rf node_modules/@loan-microservices/logger && \
    ln -sf /app/libs/common/dist node_modules/@loan-microservices/common && \
    ln -sf /app/libs/config/dist node_modules/@loan-microservices/config && \
    ln -sf /app/libs/kafka/dist node_modules/@loan-microservices/kafka && \
    ln -sf /app/libs/logger/dist node_modules/@loan-microservices/logger

EXPOSE 3000
HEALTHCHECK --interval=30s --timeout=10s --retries=3 --start-period=40s \
  CMD wget -qO- http://localhost:3000/health || exit 1
CMD ["node", "dist/main.js"]
