// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use std::sync::{Arc, Weak};

/// A live reader's view of a validated book sequence. Retiring its producer invalidates all copies.
#[derive(Debug, Clone)]
pub struct LiveBookSequence(Weak<()>);

impl LiveBookSequence {
    /// The synchronizer keeps the sole owning reference while this book is in sync.
    #[must_use]
    pub fn observe(owner: &Arc<()>) -> Self {
        Self(Arc::downgrade(owner))
    }

    /// A clear emitted to notify consumers of a lost baseline.
    #[must_use]
    pub fn retired() -> Self {
        Self(Weak::new())
    }

    #[must_use]
    pub fn is_current(&self) -> bool {
        self.0.strong_count() != 0
    }

    #[must_use]
    pub fn same_sequence(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}
