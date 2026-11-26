# Devnet

To start a consensus client, run the following:
1. Run `bash docker/devnet/clean.sh` to clean all previously generated files
2. Run `docker build -t monad-node -f docker/devnet/Dockerfile .` to build the docker image for the node
3. Run `docker run -d --volume $(pwd)/docker/devnet/monad:/monad monad-node` to run the docker container
