#!/bin/sh

geninput(){
	echo generating sample input files...

	mkdir -p sample.d

	printf '\1\0\0\0\2\0\0\0'                 > ./sample.d/timestamp.dat
	printf '\0\1\2\3\4\5\6\7\8\9\a\b\c\d\e\f' > ./sample.d/serial.dat
	printf '0123456789abcdef'                 > ./sample.d/id.dat
	printf '89abcdef01234567'                 > ./sample.d/key.dat
}

genschema(){
	jq \
		-n \
		--argjson timestamp "$(
			jq -c -n '{
				name:"timestamp",
				nullable:false,
				endian:"Little",
				dtyp:"UInt32",
			}'
		)" \
		--argjson serial "$(
			jq -c -n '{
				name:"serial",
				nullable:false,
				endian:"Little",
				dtyp:"Int64",
			}'
		)" \
		--argjson id "$(
			jq -c -n '{
				name:"id",
				nullable:false,
				endian:"Little",
				dtyp:"Int64",
			}'
		)" \
		--argjson key "$(
			jq -c -n '{
				name:"key",
				nullable:false,
				endian:"Little",
				dtyp:"Int64",
			}'
		)" \
		'{
			fields: [
				$timestamp,
				$serial,
				$id,
				$key
			]
		}'
}

test -f './sample.d/timestamp.dat' || geninput
test -f './sample.d/serial.dat' || geninput
test -f './sample.d/id.dat' || geninput
test -f './sample.d/key.dat' || geninput

genschema |
	./rs-ints2parquet \
	--data-dir './sample.d' \
	--data-ext 'dat' \
	--output-parquet-filename './sample.d/out.parquet' \
	--fsync-type nop \
	--compression uncompressed \
	--dictionary-enabled true

which parquet-read | fgrep -q parquet-read || exec sh -c '
	echo parquet-read not installed.
	echo you can install it using cargo install parquet --bin ....
	exit 1
'

parquet-read --json ./sample.d/out.parquet | jq -c
