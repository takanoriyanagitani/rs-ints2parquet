use clap::Parser;
use rs_ints2parquet::Args;

fn main() -> Result<(), std::io::Error> {
    let args = Args::parse();
    args.schema2fs2batch2parquet2file()
}
