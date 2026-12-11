FROM node:20-bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg git ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY package.json ./
# o npm já compila o baileys-caller (script "prepare") ao instalar do GitHub; só confere que o dist existe
RUN npm install --no-audit --no-fund && test -d node_modules/baileys-caller/dist
COPY server.mjs ./
EXPOSE 10000
# limite do heap abaixo dos 512 MB do Render grátis: o coletor de lixo trabalha antes de estourar
CMD ["node", "--max-old-space-size=300", "--optimize-for-size", "server.mjs"]
