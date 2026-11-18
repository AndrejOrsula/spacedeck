//! Idempotency tokens and durable submission records on the stable authority.

mod durability;
mod submission_record;
mod token;

// Shared validation/error paths used by the submission-record child.
use durability::{AUTHORITY_DURABILITY_HELPER, AUTHORITY_DURABILITY_MARKER};
use token::{authority_operation_error, validate_authority_token_identity};
