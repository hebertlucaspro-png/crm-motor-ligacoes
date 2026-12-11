FROM node:20-bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg git ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY package.json ./
RUN npm install && cd node_modules/baileys-caller && npm install && npm run build
COPY server.mjs ./
EXPOSE 10000
CMD ["node", "server.mjs"]
