// Copyright 2025 NetApp Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// SPDX-License-Identifier: Apache-2.0

use super::{
    CREATE3args, CREATE3resok, Mount, ObjRes, Result, createhow3, diropargs3, filename3,
    from_post_op_fh3, nfs_fh3, sattr3, set_atime, set_gid3, set_mode3, set_mtime, set_size3,
    set_uid3,
};
use crate::path_resolution::split_byte_path;
use bytes::Bytes;

impl Mount {
    pub async fn create_path(&self, path: &[u8], mode: Option<u32>) -> Result<ObjRes> {
        let (dir, filename) = split_byte_path(path)?;
        self.create(self.lookup_path(dir).await?.fh, filename, mode)
            .await
    }

    pub async fn create(
        &self,
        dir_fh: Bytes,
        filename: &[u8],
        mode: Option<u32>,
    ) -> Result<ObjRes> {
        self.create_with_guard(dir_fh, filename, mode, false).await
    }

    pub(crate) async fn create_guarded(
        &self,
        dir_fh: Bytes,
        filename: &[u8],
        mode: Option<u32>,
    ) -> Result<ObjRes> {
        self.create_with_guard(dir_fh, filename, mode, true).await
    }

    async fn create_with_guard(
        &self,
        dir_fh: Bytes,
        filename: &[u8],
        mode: Option<u32>,
        guarded: bool,
    ) -> Result<ObjRes> {
        crate::path_resolution::validate_leaf(filename)?;
        let attributes = sattr3 {
            mode: mode.map_or(set_mode3::default, set_mode3::TRUE),
            uid: set_uid3::default,
            gid: set_gid3::default,
            size: set_size3::default,
            atime: set_atime::default,
            mtime: set_mtime::default,
        };
        let args = CREATE3args {
            where_: diropargs3 {
                dir: nfs_fh3 { data: dir_fh },
                name: filename3(filename),
            },
            // RFC 1813 §3.3.8: only GUARDED success proves fresh creation.
            how: if guarded {
                createhow3::GUARDED(attributes)
            } else {
                createhow3::UNCHECKED(attributes)
            },
        };
        let object: Result<ObjRes> = self._create(args).await?.into();
        if guarded {
            object.map_err(|error| {
                crate::mount::incomplete_create(crate::NFSVersion::NFSv3, error, None)
            })
        } else {
            object
        }
    }
}

impl From<CREATE3resok> for Result<ObjRes> {
    fn from(value: CREATE3resok) -> Self {
        Ok(ObjRes {
            fh: from_post_op_fh3(value.obj)?,
            attr: value.obj_attributes.into(),
        })
    }
}
