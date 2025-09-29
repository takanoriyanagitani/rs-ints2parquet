use std::io;

use std::path::Path;
use std::path::PathBuf;

use io::BufRead;
use io::Write;

use clap::Parser;
use clap::ValueEnum;

use parquet::basic::Encoding;

use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::properties::WriterVersion;

use rs_primitives2rbat::arrow;

use arrow::record_batch::RecordBatch;

use rs_primitives2rbat::conv::sync::fs::FsKvStore;
use rs_primitives2rbat::datatype::BasicSchema;

pub fn reader2basic_schema<R>(rdr: R) -> Result<BasicSchema, io::Error>
where
    R: BufRead,
{
    serde_json::from_reader(rdr).map_err(io::Error::other)
}

pub fn stdin2basic_schema() -> Result<BasicSchema, io::Error> {
    reader2basic_schema(io::stdin().lock())
}

pub fn filename2basic_schema<P>(basic_schema_filename: P) -> Result<BasicSchema, io::Error>
where
    P: AsRef<Path>,
{
    let f = std::fs::File::open(basic_schema_filename)?;
    let br = io::BufReader::new(f);
    reader2basic_schema(br)
}

pub fn colname2fullpath(dirname: &Path, colname: &str, ext: &str) -> PathBuf {
    dirname.join(colname).with_extension(ext)
}

pub fn key2filename_new(dirname: PathBuf, ext: String) -> impl Fn(&str) -> PathBuf {
    move |colname: &str| colname2fullpath(&dirname, colname, &ext)
}

pub fn fs2batch(sch: BasicSchema, dirname: PathBuf, ext: String) -> Result<RecordBatch, io::Error> {
    rs_primitives2rbat::conv::sync::fs::fs2batch(
        sch,
        FsKvStore {
            key2filename: key2filename_new(dirname, ext),
        },
    )
}

pub fn schema2fs2batch<P>(
    basic_schema_filename: Option<P>,
    dirname: PathBuf,
    ext: String,
) -> Result<RecordBatch, io::Error>
where
    P: AsRef<Path>,
{
    let sch: BasicSchema = match basic_schema_filename {
        Some(filename) => filename2basic_schema(filename),
        None => stdin2basic_schema(),
    }?;
    fs2batch(sch, dirname, ext)
}

pub fn batch2parquet<W>(
    b: &RecordBatch,
    wtr: W,
    props: Option<WriterProperties>,
) -> Result<W, io::Error>
where
    W: Write + Send,
{
    let mut pw = parquet::arrow::arrow_writer::ArrowWriter::try_new(wtr, b.schema(), props)?;
    pw.write(b)?;
    pw.into_inner().map_err(io::Error::other)
}

pub fn fsync_nop(_: &mut std::fs::File) -> Result<(), io::Error> {
    Ok(())
}

pub fn fsync_dat(f: &mut std::fs::File) -> Result<(), io::Error> {
    f.sync_data()
}

pub fn fsync_all(f: &mut std::fs::File) -> Result<(), io::Error> {
    f.sync_all()
}

#[derive(Debug, Clone, Copy, PartialEq, Parser)]
pub enum FsyncType {
    /// No fsync.
    Nop,

    /// fsync_data(for linux).
    Dat,

    /// fsync.
    All,
}

impl core::str::FromStr for FsyncType {
    type Err = io::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "nop" | "nope" | "none" => Ok(Self::Nop),
            "dat" | "data" | "fsync_data" => Ok(Self::Dat),
            "all" | "fsync" => Ok(Self::All),
            _ => Err(io::Error::other("invalid fsync type")),
        }
    }
}

pub fn typ2fsync(styp: FsyncType) -> fn(&mut std::fs::File) -> Result<(), io::Error> {
    match styp {
        FsyncType::Nop => fsync_nop,
        FsyncType::Dat => fsync_dat,
        FsyncType::All => fsync_all,
    }
}

pub fn batch2file<P, F>(
    b: &RecordBatch,
    parquet_filename: P,
    props: Option<WriterProperties>,
    fsync: F,
) -> Result<(), io::Error>
where
    P: AsRef<Path>,
    F: Fn(&mut std::fs::File) -> Result<(), io::Error>,
{
    let f = std::fs::File::create(parquet_filename)?;
    let bw = io::BufWriter::new(f);
    let mut wrote = batch2parquet(b, bw, props)?;
    wrote.flush()?;
    let mut wfile = wrote.into_inner()?;
    wfile.flush()?;
    fsync(&mut wfile)?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, ValueEnum)]
pub enum Compression {
    UNCOMPRESSED,
    SNAPPY,
    #[allow(non_camel_case_types)]
    LZ4_RAW,
}

impl From<Compression> for parquet::basic::Compression {
    fn from(c: Compression) -> Self {
        match c {
            Compression::UNCOMPRESSED => Self::UNCOMPRESSED,
            Compression::SNAPPY => Self::SNAPPY,
            Compression::LZ4_RAW => Self::LZ4_RAW,
        }
    }
}

#[derive(Debug, Parser)]
pub struct Args {
    /// The path to the basic schema. Keep this empty to use stdin instead.
    #[clap(short, long)]
    pub basic_schema_filename: Option<String>,

    /// The path to the directory containing the raw data.
    #[clap(short, long)]
    pub data_dir: String,

    /// The extension of the data files.
    #[clap(short, long)]
    pub data_ext: String,

    /// The save path for the parquet file.
    #[clap(short, long)]
    pub output_parquet_filename: String,

    /// The type of the fsync.
    #[clap(short, long, value_enum)]
    pub fsync_type: Option<FsyncType>,

    /// The type of the compression.
    #[clap(short, long, value_enum)]
    pub compression: Option<Compression>,

    /// The type of the encoding when dictionary is not enabled.
    #[clap(short, long, value_enum)]
    pub encoding: Option<Encoding>,

    /// Enables dictionary encoding.
    #[clap(short, long)]
    pub dictionary_enabled: Option<bool>,

    /// The size of the dictionary page in bytes.
    #[clap(short, long)]
    pub dictionary_page_size_limit: Option<usize>,

    /// Max number of rows in a row group.
    #[clap(short, long)]
    pub max_row_group_size: Option<usize>,

    /// Max number of rows in a data page.
    #[clap(short, long)]
    pub data_page_row_count_limit: Option<usize>,

    /// Max size of a data page in bytes.
    #[clap(short, long)]
    pub data_page_size_limit: Option<usize>,

    /// Max length of statistics in the column index.
    #[clap(short, long)]
    pub column_index_truncate_length: Option<usize>,

    /// Writes statistics to the data page headers.
    #[clap(short, long)]
    pub write_page_header_statistics: Option<bool>,

    /// Enables bloom filter.
    #[clap(short, long)]
    pub bloom_filter_enabled: Option<bool>,

    /// The probability parameter for the bloom filter.
    #[clap(short, long)]
    pub bloom_filter_fpp: Option<f64>,

    /// The estimated number of distinct values for the bloom filter.
    #[clap(short, long)]
    pub bloom_filter_ndv: Option<u64>,

    /// Enables statistics.
    #[clap(short, long, value_enum)]
    pub statistics_enabled: Option<EnabledStatistics>,

    /// The version of the writer.
    #[clap(short, long, value_enum)]
    pub writer_version: Option<WriterVersion>,

    /// Enables coerce arrow types.
    #[clap(short, long)]
    pub coerce_types: Option<bool>,
}

impl Args {
    pub fn to_props(&self) -> WriterProperties {
        let mut bldr = WriterProperties::builder();
        if let Some(v) = self.compression {
            bldr = bldr.set_compression(v.into());
        }
        if let Some(v) = self.encoding {
            bldr = bldr.set_encoding(v);
        }
        if let Some(v) = self.dictionary_enabled {
            bldr = bldr.set_dictionary_enabled(v);
        }
        if let Some(v) = self.dictionary_page_size_limit {
            bldr = bldr.set_dictionary_page_size_limit(v);
        }
        if let Some(v) = self.max_row_group_size {
            bldr = bldr.set_max_row_group_size(v);
        }
        if let Some(v) = self.data_page_row_count_limit {
            bldr = bldr.set_data_page_row_count_limit(v);
        }
        if let Some(v) = self.data_page_size_limit {
            bldr = bldr.set_data_page_size_limit(v);
        }
        if let Some(v) = self.column_index_truncate_length {
            bldr = bldr.set_column_index_truncate_length(Some(v));
        }
        if let Some(v) = self.write_page_header_statistics {
            bldr = bldr.set_write_page_header_statistics(v);
        }
        if let Some(v) = self.bloom_filter_enabled {
            bldr = bldr.set_bloom_filter_enabled(v);
        }
        if let Some(v) = self.bloom_filter_fpp {
            bldr = bldr.set_bloom_filter_fpp(v);
        }
        if let Some(v) = self.bloom_filter_ndv {
            bldr = bldr.set_bloom_filter_ndv(v);
        }
        if let Some(v) = self.statistics_enabled {
            bldr = bldr.set_statistics_enabled(v);
        }
        if let Some(v) = self.writer_version {
            bldr = bldr.set_writer_version(v);
        }
        if let Some(v) = self.coerce_types {
            bldr = bldr.set_coerce_types(v);
        }

        bldr.build()
    }
}

impl Args {
    pub fn schema2fs2batch2parquet2file(self) -> Result<(), io::Error> {
        let props = self.to_props();
        let fsync = typ2fsync(self.fsync_type.unwrap_or(FsyncType::Nop));
        let rb = schema2fs2batch(
            self.basic_schema_filename.as_deref(),
            self.data_dir.into(),
            self.data_ext,
        )?;
        batch2file(&rb, self.output_parquet_filename, Some(props), fsync)
    }
}
