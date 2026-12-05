FROM node:22-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY inventory.js raft.js raft-test.mjs ./

CMD ["node", "raft-test.mjs"]