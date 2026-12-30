//! What the verified reads of an [`EezClient`](super::EezClient) have covered.

use std::{
    sync::{Mutex, PoisonError},
    time::Duration,
};

use alloy_rpc_types_eth::EIP1186AccountProofResponse;
use eez_hopr_rpc::{types::BlockRef, verify::VerifyError};

use super::BlockTag;

/// One answer of the node that passed verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedRead {
    /// Block the answer was read at.
    pub block_number: u64,
    /// Trusted hash of that block.
    pub block_hash: [u8; 32],
    /// State root that the proofs were checked against.
    pub state_root: [u8; 32],
    /// Configured block tag of the client.
    pub tier: BlockTag,
    /// Decoded state fields that were compared with proven slots.
    pub values: usize,
    /// Storage proofs that were checked.
    pub storage_proofs: usize,
    /// Account proofs that were checked.
    pub account_proofs: usize,
    /// Time spent checking the proofs, without fetching them.
    pub duration: Duration,
}

/// Snapshot of the verification statistics of a client, with totals since it was created.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VerificationStats {
    /// Answers that passed verification.
    pub reads: u64,
    /// Total of [`VerifiedRead::values`].
    pub values: u64,
    /// Total of [`VerifiedRead::storage_proofs`].
    pub storage_proofs: u64,
    /// Total of [`VerifiedRead::account_proofs`].
    pub account_proofs: u64,
    /// Total of [`VerifiedRead::duration`].
    pub duration: Duration,
    /// Answers that failed verification.
    pub rejected: u64,
    /// The latest answer that passed.
    pub last_read: Option<VerifiedRead>,
    /// Why the latest rejected answer failed. It stays after later reads pass.
    pub last_error: Option<String>,
}

#[derive(Debug, Default)]
pub(super) struct Recorder(Mutex<VerificationStats>);

impl Recorder {
    pub fn snapshot(&self) -> VerificationStats {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub fn passed(&self, read: VerifiedRead) {
        let mut stats = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        stats.reads += 1;
        stats.values += read.values as u64;
        stats.storage_proofs += read.storage_proofs as u64;
        stats.account_proofs += read.account_proofs as u64;
        stats.duration += read.duration;
        stats.last_read = Some(read);
    }

    pub fn rejected(&self, error: &VerifyError) {
        let mut stats = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        stats.rejected += 1;
        stats.last_error = Some(error.to_string());
    }
}

/// The counts of one answer, for [`VerifiedRead`].
pub(super) fn read_of(
    block: &BlockRef,
    proofs: &[EIP1186AccountProofResponse],
    values: usize,
    tier: BlockTag,
    duration: Duration,
) -> VerifiedRead {
    VerifiedRead {
        block_number: block.number,
        block_hash: block.hash.0,
        state_root: block.state_root.0,
        tier,
        values,
        storage_proofs: proofs.iter().map(|proof| proof.storage_proof.len()).sum(),
        account_proofs: proofs.len(),
        duration,
    }
}
