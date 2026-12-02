//! Prepares small payloads using the deployment's advertised inline limit.

use super::staging::{PreparedContent, PreparedContentKind, UploadContinuity};
use crate::{Client, ClientError, PayloadSource, Result};
use bytes::BytesMut;
use futures::StreamExt;
use loonfs_types::{
    NamespaceId, FEATURE_COMMIT_INLINE_CONTENT, LIMIT_COMMIT_MAX_INLINE_CONTENT_BYTES_PER_OPERATION,
};

impl Client {
    pub(crate) async fn inline_content_limit(&self) -> Result<Option<usize>> {
        let capabilities = self.get_capabilities().await?;
        if !capabilities.supports(FEATURE_COMMIT_INLINE_CONTENT) {
            return Ok(None);
        }
        Ok(capabilities
            .limits
            .get(LIMIT_COMMIT_MAX_INLINE_CONTENT_BYTES_PER_OPERATION)
            .and_then(|limit| usize::try_from(*limit).ok())
            .filter(|limit| *limit < usize::MAX))
    }

    pub(crate) async fn prepare_file_source(
        &self,
        namespace_id: &NamespaceId,
        mut source: PayloadSource,
        continuity: UploadContinuity<'_>,
    ) -> Result<PreparedContent> {
        // A missing actor fails before the source is read, so a caller
        // streaming standard input keeps its bytes.
        self.mutation_actor()?;
        // A resumed upload rejoins the session that its record describes, so
        // it stays staged and needs no capability document. A source that
        // reports a length above the inline limit is staged without a read
        // here, so a length that no transport accepts is refused before the
        // source is read.
        let inline_limit = match continuity.resume {
            Some(_) => None,
            None => self.inline_content_limit().await?,
        }
        .filter(|limit| {
            source
                .size_bytes()
                .is_none_or(|size| usize::try_from(size).is_ok_and(|size| size <= *limit))
        });
        if let Some(limit) = inline_limit {
            let (mut stream, size_bytes) = source.into_stream();
            let mut buffered = BytesMut::new();
            while buffered.len() <= limit {
                let Some(chunk) = stream.next().await else {
                    return Ok(PreparedContent {
                        kind: PreparedContentKind::Inline(buffered.to_vec()),
                    });
                };
                let mut chunk = chunk
                    .map_err(|error| ClientError::Io(format!("reading upload content: {error}")))?;
                let take = chunk.len().min(limit + 1 - buffered.len());
                buffered.extend_from_slice(&chunk.split_to(take));
                if buffered.len() > limit {
                    stream = futures::stream::iter([Ok(buffered.freeze()), Ok(chunk)])
                        .chain(stream)
                        .boxed();
                    break;
                }
            }
            source = PayloadSource { stream, size_bytes };
        }
        self.stage_source_as_content_ref(namespace_id, source, continuity)
            .await
    }
}
