use std::{fs, io::Write, os::unix::fs::PermissionsExt, path::Path};

use anyhow::{Context, Result, bail};
use atomic_write_file::AtomicWriteFile;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use snow::{Builder, params::NoiseParams};

#[derive(Debug, Clone)]
pub struct Identity {
    pub private: [u8; 32],
    pub public: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct StoredIdentity {
    private: String,
    public: String,
}

impl Identity {
    pub fn load_or_create(path: &Path) -> Result<Self> {
        if path.exists() {
            let raw =
                fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
            let stored: StoredIdentity = serde_json::from_str(&raw)?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))
                .with_context(|| format!("securing {}", path.display()))?;
            return Ok(Self {
                private: decode_32(&stored.private)?,
                public: decode_32(&stored.public)?,
            });
        }

        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let params: NoiseParams = "Noise_KKpsk2_25519_ChaChaPoly_SHA256".parse()?;
        let keypair = Builder::new(params).generate_keypair()?;
        let private: [u8; 32] = keypair
            .private
            .try_into()
            .map_err(|_| anyhow::anyhow!("bad private key length"))?;
        let public: [u8; 32] = keypair
            .public
            .try_into()
            .map_err(|_| anyhow::anyhow!("bad public key length"))?;

        let stored = StoredIdentity {
            private: URL_SAFE_NO_PAD.encode(private),
            public: URL_SAFE_NO_PAD.encode(public),
        };
        let mut file = AtomicWriteFile::open(path)
            .with_context(|| format!("opening {} for atomic write", path.display()))?;
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("securing temporary identity for {}", path.display()))?;
        file.write_all(&serde_json::to_vec_pretty(&stored)?)
            .with_context(|| format!("writing {}", path.display()))?;
        file.commit()
            .with_context(|| format!("committing {}", path.display()))?;

        Ok(Self { private, public })
    }

    pub fn client_id(&self) -> String {
        URL_SAFE_NO_PAD.encode(self.public)
    }
}

fn decode_32(value: &str) -> Result<[u8; 32]> {
    let bytes = URL_SAFE_NO_PAD.decode(value)?;
    if bytes.len() != 32 {
        bail!("identity key is {} bytes, expected 32", bytes.len());
    }
    Ok(bytes.try_into().expect("length checked"))
}
