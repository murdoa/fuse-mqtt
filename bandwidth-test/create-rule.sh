#!/bin/bash

echo "BW $1 DELAY $2 QUEUE $3"

dnctl pipe 1 config bw $1 delay $2 queue $3
pfctl -a ts -f rules.txt
