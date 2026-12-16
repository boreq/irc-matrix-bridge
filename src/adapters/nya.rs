use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use reqwest::multipart::{Form, Part};
use reqwest::{Client, Url};
use serde::Deserialize;

use crate::application::ports::FileHost;
use crate::domain::{AttachmentFile, UploadUrl};

pub struct NyaFileHost {
    client: Client,
    base: Url,
}

impl NyaFileHost {
    pub fn new(base: &str) -> anyhow::Result<Self> {
        let base = Url::parse(base).with_context(|| format!("invalid file host `{base}`"))?;
        let client = Client::builder().timeout(Duration::from_secs(60)).build()?;
        Ok(Self { client, base })
    }
}

#[async_trait]
impl FileHost for NyaFileHost {
    async fn upload(&self, file: &AttachmentFile) -> anyhow::Result<UploadUrl> {
        let part = Part::bytes(file.data().to_vec())
            .file_name(file.name().to_owned())
            .mime_str(file.mime_type())?;
        let form = Form::new().text("expires", "0").part("file", part);
        let response = self
            .client
            .post(self.base.join("/api/file/upload")?)
            .multipart(form)
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            bail!("file host returned {status}: {body}");
        }
        let uploaded: UploadResponse = response.json().await?;
        let file = uploaded
            .files
            .into_iter()
            .next()
            .context("file host returned no files")?;
        Ok(UploadUrl::new(self.base.join(&file.url)?.as_str())?)
    }
}

#[derive(Deserialize)]
struct UploadResponse {
    files: Vec<UploadedFile>,
}

#[derive(Deserialize)]
struct UploadedFile {
    url: String,
}
