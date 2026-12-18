//! Adapt the existing, verified message and account to the file engine.
use super::*;
use desktop_download as desktop;

impl Source<'_> {
    pub async fn description(&self) -> desktop::Result<desktop::Description> {
        let state = self.reference.read().await;
        let current = state
            .as_ref()
            .map_err(|&reason| desktop::Error::Host(reason))?;
        Ok(desktop::Description {
            identity: self.identity.clone(),
            total: self.size,
            dc: current.dc,
            location: current.location.clone(),
            revision: current.revision,
        })
    }

    async fn desktop_control<T>(
        &self,
        operation: impl Future<Output = desktop::Result<T>>,
        timeout: &'static str,
    ) -> desktop::Result<T> {
        self.pool
            .control_timeout(Duration::from_secs(60), operation)
            .await
            .map_err(|e| desktop::Error::Host(e.stage(timeout)))?
    }
}

fn cdn_error(error: ControlError) -> desktop::Error {
    match error {
        ControlError::Stopped(reason) => desktop::Error::Host(reason),
        ControlError::Rpc(InvocationError::Rpc(e))
            if e.is("FILE_TOKEN_INVALID") || e.is("REQUEST_TOKEN_INVALID") =>
        {
            desktop::Error::Token
        }
        ControlError::Rpc(InvocationError::Rpc(e))
            if e.code == 401 && e.is("AUTH_KEY_UNREGISTERED") =>
        {
            desktop::Error::Unregistered
        }
        ControlError::Rpc(InvocationError::Rpc(e)) if (500..=599).contains(&e.code) => {
            desktop::Error::Server
        }
        // The control client has already delivered waits to the shared gate.
        ControlError::Rpc(e) => desktop::Error::Host(classify(e)),
    }
}

impl desktop::Host for Source<'_> {
    async fn config(&self) -> desktop::Result<Vec<tl::enums::DcOption>> {
        self.desktop_control(self.pool.desktop_config(), "resolve_timeout")
            .await
    }

    async fn access(&self, dc: i32, stale: Option<u64>) -> desktop::Result<desktop::Access> {
        // A missing authorization reply is ambiguous. Never replay the import.
        self.desktop_control(self.pool.desktop_access(dc, stale), "media_auth_timeout")
            .await
    }

    async fn refresh(&self, revision: u32) -> desktop::Result<desktop::Description> {
        Source::refresh(self, revision)
            .await
            .map_err(desktop::Error::Host)?;
        self.description().await
    }

    async fn cdn_keys(&self) -> desktop::Result<Vec<tl::enums::CdnPublicKey>> {
        self.desktop_control(
            async {
                let tl::enums::CdnConfig::Config(config) = self
                    .pool
                    .control_rpc(|| self.client.invoke(&tl::functions::help::GetCdnConfig {}))
                    .await
                    .map_err(cdn_error)?;
                Ok(config.public_keys)
            },
            "rpc_timeout",
        )
        .await
    }

    async fn hashes(
        &self,
        source: i32,
        token: &[u8],
        offset: u64,
    ) -> desktop::Result<Vec<tl::enums::FileHash>> {
        let query = tl::functions::upload::GetCdnFileHashes {
            file_token: token.to_vec(),
            offset: offset as i64,
        };
        self.desktop_control(
            async {
                self.pool
                    .control_rpc_at(Some(source), || self.client.invoke_in_dc(source, &query))
                    .await
                    .map_err(cdn_error)
            },
            "rpc_timeout",
        )
        .await
    }

    async fn reupload(
        &self,
        source: i32,
        token: &[u8],
        request: &[u8],
    ) -> desktop::Result<Vec<tl::enums::FileHash>> {
        let query = tl::functions::upload::ReuploadCdnFile {
            file_token: token.to_vec(),
            request_token: request.to_vec(),
        };
        self.desktop_control(
            async {
                self.pool
                    .control_rpc_at(Some(source), || self.client.invoke_in_dc(source, &query))
                    .await
                    .map_err(cdn_error)
            },
            "media_reupload_timeout",
        )
        .await
    }
}
