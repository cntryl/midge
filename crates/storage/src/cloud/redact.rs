//! Request targets for error text, logs and `Debug` output, without the parts
//! that can carry a credential.

/// `url` without its user info, query and fragment. A SAS token, a signature
/// and a resumable upload session all travel in the query, so a request URL
/// must pass through here before it becomes text.
pub(crate) fn url_without_secrets(url: &str) -> String {
    let target = url.split(['?', '#']).next().unwrap_or_default();
    let Some((scheme, rest)) = target.split_once("://") else {
        return target.rsplit('@').next().unwrap_or_default().to_string();
    };
    let authority_end = rest.find('/').unwrap_or(rest.len());
    let (authority, path) = rest.split_at(authority_end);
    let host = authority.rsplit('@').next().unwrap_or_default();
    format!("{scheme}://{host}{path}")
}

/// A failed request to a credential endpoint, named by `operation` and origin
/// only. Such a URL can be a secret as a whole, down to its path.
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub(crate) fn credential_request_error(
    operation: &str,
    error: reqwest::Error,
) -> cntryl_midge_core::MidgeError {
    let origin = error.url().map(|url| url.origin().ascii_serialization());
    let error = error.without_url();
    cntryl_midge_core::MidgeError::Internal(match origin {
        Some(origin) => format!("{operation}: {error} ({origin})"),
        None => format!("{operation}: {error}"),
    })
}

#[cfg(test)]
mod tests {
    use super::url_without_secrets;

    #[test]
    fn should_drop_secrets_when_url_carries_credentials() {
        // Arrange
        let cases = [
            (
                "https://acct.example/box/a%20b.sst?sv=1&sig=MADEUP",
                "https://acct.example/box/a%20b.sst",
            ),
            (
                "http://user:MADEUP@127.0.0.1:9000/box/a@b",
                "http://127.0.0.1:9000/box/a@b",
            ),
            (
                "https://user:MADEUP@acct.example?sig=MADEUP#MADEUP",
                "https://acct.example",
            ),
            (
                "https://acct.example/box#MADEUP",
                "https://acct.example/box",
            ),
            ("user:MADEUP@acct.example?sig=MADEUP", "acct.example"),
            ("http://localhost:9000", "http://localhost:9000"),
        ];

        // Act
        let targets = cases.map(|(url, _)| url_without_secrets(url));

        // Assert
        assert_eq!(targets, cases.map(|(_, target)| target.to_string()));
    }
}
