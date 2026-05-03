use std::path::PathBuf;
use std::process::Stdio;

use async_zip::{Compression, ZipEntryBuilder};
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort, async_trait};
use tokio::io::BufReader;
use tokio_util::compat::TokioAsyncReadCompatExt as _;

use crate::{
    actor::job::{
        JobId,
        task::uploader::{self},
    },
    grpc::SubmitResponse,
    oolw,
};

pub(crate) struct Collector;

pub(crate) struct State {
    uploader: ActorRef<uploader::Message>,
}

pub(crate) struct Message {
    pub(crate) id: JobId,
    pub(crate) temp_dir: PathBuf,
    pub(crate) upload_location: String,
    pub(crate) action_name: String,
    pub(crate) sources: Vec<Source>,
    pub(crate) reply: RpcReplyPort<SubmitResponse>,
}

#[derive(Debug)]
pub(crate) enum Destination {
    AsIs,
    Rename(PathBuf),
}

#[derive(Debug)]
pub(crate) enum Source {
    Path {
        src: PathBuf,
        dst: Destination,
    },
    Command {
        cmd: String,
        args: Vec<String>,
        dst: PathBuf,
    },
}

#[async_trait]
impl Actor for Collector {
    type Msg = Message;
    type State = State;
    type Arguments = ActorRef<uploader::Message>;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        uploader: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(State { uploader })
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        message: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        let Message {
            id,
            temp_dir,
            upload_location,
            action_name: _,
            sources,
            reply,
        } = message;

        let zip_path = temp_dir.join(format!("{}.zst", id.to_string()));
        let output = oolw!(tokio::fs::File::create(&zip_path).await, Ok(()));
        let mut zip = async_zip::tokio::write::ZipFileWriter::with_tokio(output);

        for source in sources {
            log::info!("handling {source:?}");
            match source {
                Source::Path { src, dst } => {
                    let dst = match dst {
                        Destination::AsIs => src.clone(),
                        Destination::Rename(dst) => dst,
                    };
                    oolw!(
                        write_path_entry(&mut zip, &src, &dst, &zip_path).await,
                        Ok(())
                    );
                }
                Source::Command { cmd, args, dst } => {
                    oolw!(
                        write_command_entry(&mut zip, &cmd, &args, &dst, &zip_path).await,
                        Ok(())
                    );
                }
            }
        }

        zip.close().await?;

        log::info!(
            "collecting done for '{:?}', sending to uploader",
            zip_path.canonicalize()
        );

        state.uploader.send_message(uploader::Message {
            id,
            zip: zip_path,
            upload_location,
            reply,
        })?;

        Ok(())
    }
}

pub(crate) async fn write_path_entry(
    zip: &mut async_zip::tokio::write::ZipFileWriter<tokio::fs::File>,
    src: &PathBuf,
    dst: &PathBuf,
    output_path: &PathBuf,
) -> Result<(), ActorProcessingErr> {
    let entry = ZipEntryBuilder::new(dst.to_string_lossy().into_owned().into(), Compression::Zstd);

    let result = async {
        let mut entry_writer = zip.write_entry_stream(entry).await?;
        let src_file = tokio::fs::File::open(src).await?;
        futures_util::io::copy(&mut src_file.compat(), &mut entry_writer).await?;
        entry_writer.close().await?;
        Ok::<_, ActorProcessingErr>(())
    }
    .await;

    if result.is_err() {
        tokio::fs::remove_file(output_path).await.ok();
    }

    result
}

pub(crate) async fn write_command_entry(
    zip: &mut async_zip::tokio::write::ZipFileWriter<tokio::fs::File>,
    cmd: &str,
    args: &[String],
    dst: &PathBuf,
    output_path: &PathBuf,
) -> Result<(), ActorProcessingErr> {
    log::info!("running '{cmd} {args:?}");
    let mut command = tokio::process::Command::new(cmd);
    command.args(args);
    command.stdout(Stdio::piped());

    log::info!("running {command:?}");
    let mut child = command.spawn()?;
    let Some(stdout) = child.stdout.take() else {
        return Ok(());
    };

    let reader = BufReader::new(stdout);
    let entry = ZipEntryBuilder::new(dst.to_string_lossy().into_owned().into(), Compression::Zstd);

    let result = async {
        let mut entry_writer = zip.write_entry_stream(entry).await?;
        futures_util::io::copy(&mut reader.compat(), &mut entry_writer).await?;
        entry_writer.close().await?;
        Ok::<_, ActorProcessingErr>(())
    }
    .await;

    if result.is_err() {
        tokio::fs::remove_file(output_path).await.ok();
    }

    result
}
