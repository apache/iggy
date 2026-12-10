// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The AWS partitions: which one a region or an S3 service endpoint is in,
//! and the hosts of its services.

use url::Url;

/// An AWS partition that this node knows the domain of. A region of any
/// other partition needs an explicit endpoint, as a host guessed from
/// `amazonaws.com` would not answer for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AwsPartition {
    /// The commercial regions, `aws`, under `amazonaws.com`.
    Aws,
    /// The regions in China, `aws-cn`, under `amazonaws.com.cn`.
    China,
    /// The `us-gov` regions, `aws-us-gov`, under `amazonaws.com`.
    GovCloud,
    /// The `us-iso` regions, `aws-iso`, under `c2s.ic.gov`.
    Iso,
    /// The `us-isob` regions, `aws-iso-b`, under `sc2s.sgov.gov`.
    IsoB,
}

/// The first word of the regions of the `aws` partition.
const AWS_AREAS: [&str; 9] = ["us", "eu", "ap", "sa", "ca", "me", "af", "il", "mx"];

/// What precedes the region in the host of an S3 service endpoint.
const S3_SERVICE_PREFIXES: [&str; 5] = [
    "s3.",
    "s3-",
    "s3.dualstack.",
    "s3-fips.",
    "s3-fips.dualstack.",
];

const PARTITIONS: [AwsPartition; 5] = [
    AwsPartition::Aws,
    AwsPartition::China,
    AwsPartition::GovCloud,
    AwsPartition::Iso,
    AwsPartition::IsoB,
];

impl AwsPartition {
    /// The partition of `region`, such as `eu-central-1`. `None` for a name
    /// that is no region, and for a region of a partition that this node
    /// does not know, such as `eu-isoe-west-1`.
    #[must_use]
    pub fn of_region(region: &str) -> Option<Self> {
        if !is_region(region) {
            return None;
        }
        let mut words = region.split('-');
        let (Some(area), Some(qualifier)) = (words.next(), words.next()) else {
            return None;
        };
        match (area, qualifier) {
            ("cn", _) => Some(Self::China),
            ("us", "gov") => Some(Self::GovCloud),
            ("us", "iso") => Some(Self::Iso),
            ("us", "isob") => Some(Self::IsoB),
            (_, qualifier) if qualifier.starts_with("iso") => None,
            (area, _) if AWS_AREAS.contains(&area) => Some(Self::Aws),
            _ => None,
        }
    }

    /// The name of the partition, as the ARNs in it spell it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Aws => "aws",
            Self::China => "aws-cn",
            Self::GovCloud => "aws-us-gov",
            Self::Iso => "aws-iso",
            Self::IsoB => "aws-iso-b",
        }
    }

    /// The domain that the hosts of the partition's services end with.
    #[must_use]
    pub const fn dns_suffix(self) -> &'static str {
        match self {
            Self::Aws | Self::GovCloud => "amazonaws.com",
            Self::China => "amazonaws.com.cn",
            Self::Iso => "c2s.ic.gov",
            Self::IsoB => "sc2s.sgov.gov",
        }
    }

    /// The base URL of S3 in `region`, `None` when the region is in no
    /// partition that this node knows.
    #[must_use]
    pub fn s3_endpoint(region: &str) -> Option<String> {
        Self::service_endpoint("s3", region)
    }

    /// The base URL of STS in `region`, `None` when the region is in no
    /// partition that this node knows.
    #[must_use]
    pub fn sts_endpoint(region: &str) -> Option<String> {
        Self::service_endpoint("sts", region)
    }

    fn service_endpoint(service: &str, region: &str) -> Option<String> {
        let partition = Self::of_region(region)?;
        Some(format!(
            "https://{service}.{region}.{}",
            partition.dns_suffix()
        ))
    }

    /// The partition of `endpoint` when it is the base URL of the S3 service
    /// of AWS, such as `https://s3.eu-central-1.amazonaws.com`, and `None`
    /// for any other URL. Other hosts below `amazonaws.com`, such as a load
    /// balancer in front of another store, are not the S3 service, so a
    /// copy request sent to them would look the source bucket up elsewhere.
    pub(super) fn of_endpoint(endpoint: &Url) -> Option<Self> {
        let bare = endpoint.scheme() == "https"
            && endpoint.port().is_none()
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.path() == "/"
            && endpoint.query().is_none()
            && endpoint.fragment().is_none();
        if !bare {
            return None;
        }
        let host = endpoint.host_str()?;
        if host == "s3.amazonaws.com" {
            return Some(Self::Aws);
        }
        PARTITIONS.into_iter().find(|partition| {
            host.strip_suffix(partition.dns_suffix())
                .and_then(|service| service.strip_suffix('.'))
                .is_some_and(|service| {
                    S3_SERVICE_PREFIXES.iter().any(|prefix| {
                        service
                            .strip_prefix(prefix)
                            .is_some_and(|region| Self::of_region(region) == Some(*partition))
                    })
                })
        })
    }
}

/// Whether `name` has the shape of an AWS region, such as `eu-central-1`.
fn is_region(name: &str) -> bool {
    let parts: Vec<&str> = name.split('-').collect();
    let Some((number, words)) = parts.split_last() else {
        return false;
    };
    words.len() >= 2
        && words
            .iter()
            .all(|word| !word.is_empty() && word.bytes().all(|byte| byte.is_ascii_lowercase()))
        && !number.is_empty()
        && number.bytes().all(|byte| byte.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_regions_when_resolving_their_partition_should_know_each_domain_and_refuse_the_rest() {
        for (region, partition, s3, sts) in [
            (
                "eu-central-1",
                AwsPartition::Aws,
                "https://s3.eu-central-1.amazonaws.com",
                "https://sts.eu-central-1.amazonaws.com",
            ),
            (
                "cn-north-1",
                AwsPartition::China,
                "https://s3.cn-north-1.amazonaws.com.cn",
                "https://sts.cn-north-1.amazonaws.com.cn",
            ),
            (
                "us-gov-west-1",
                AwsPartition::GovCloud,
                "https://s3.us-gov-west-1.amazonaws.com",
                "https://sts.us-gov-west-1.amazonaws.com",
            ),
            (
                "us-iso-east-1",
                AwsPartition::Iso,
                "https://s3.us-iso-east-1.c2s.ic.gov",
                "https://sts.us-iso-east-1.c2s.ic.gov",
            ),
            (
                "us-isob-east-1",
                AwsPartition::IsoB,
                "https://s3.us-isob-east-1.sc2s.sgov.gov",
                "https://sts.us-isob-east-1.sc2s.sgov.gov",
            ),
        ] {
            assert_eq!(AwsPartition::of_region(region), Some(partition), "{region}");
            assert_eq!(AwsPartition::s3_endpoint(region).as_deref(), Some(s3));
            assert_eq!(AwsPartition::sts_endpoint(region).as_deref(), Some(sts));
        }
        for unknown in [
            "",
            "auto",
            "us-east",
            "US-east-1",
            "eu-isoe-west-1",
            "us-isof-south-1",
            "eusc-de-east-1",
            "xx-east-1",
        ] {
            assert_eq!(AwsPartition::of_region(unknown), None, "{unknown}");
            assert_eq!(AwsPartition::s3_endpoint(unknown), None, "{unknown}");
            assert_eq!(AwsPartition::sts_endpoint(unknown), None, "{unknown}");
        }
    }

    #[test]
    fn given_s3_endpoints_of_the_iso_partitions_when_reading_their_partition_should_match_the_domain()
     {
        let partition = |endpoint: &str| AwsPartition::of_endpoint(&Url::parse(endpoint).unwrap());

        assert_eq!(
            partition("https://s3.us-iso-east-1.c2s.ic.gov"),
            Some(AwsPartition::Iso)
        );
        assert_eq!(
            partition("https://s3.us-isob-east-1.sc2s.sgov.gov"),
            Some(AwsPartition::IsoB)
        );
        assert_eq!(partition("https://s3.us-iso-east-1.amazonaws.com"), None);
        assert_eq!(partition("https://s3.us-east-1.c2s.ic.gov"), None);
    }
}
