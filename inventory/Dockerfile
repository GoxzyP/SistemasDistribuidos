FROM node:22-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY inventory.js raft-consensus.mjs ./

EXPOSE 8005
EXPOSE 9005

CMD ["node", "inventory.js"]