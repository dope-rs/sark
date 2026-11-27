use std::{convert, num::NonZero, slice};

use o3::buffer::{
    storage::inline,
    write::{self, Sink, consume},
};

#[repr(u8)]
enum Target<'a> {
    Inline { used: u8, output: inline::Append<'a> },
    Owned(write::Staged<&'a mut Vec<u8>, usize>),
}

impl Target<'_> {
    fn remaining(&mut self) -> usize {
        match self {
            Self::Inline { used, output } => output.as_mut().len() - usize::from(*used),
            Self::Owned(output) => output.capacity() - output.len(),
        }
    }

    fn write(&mut self, bytes: &[u8]) -> Result<(), consume::Error> {
        match self {
            Self::Inline { used, output } => {
                let mut writer = write::Slice::new(&mut output.as_mut()[usize::from(*used)..]);
                writer.write_slice(bytes)?;
                // The original Append has a u8 length and admits this whole suffix.
                *used += writer.finish() as u8;
                Ok(())
            }
            Self::Owned(output) => output.write_slice(bytes),
        }
    }
}

pub(crate) struct Writer<'a> {
    target: Target<'a>,
    failed: Option<NonZero<usize>>,
}

#[derive(Debug)]
pub(crate) enum WriteError {
    Write {
        expected: usize,
        written: usize,
        additional: usize,
    },
    Length {
        expected: usize,
        actual: usize,
    },
}

impl<'a> Writer<'a> {
    pub(crate) fn inline(output: inline::Append<'a>) -> Self {
        Self { target: Target::Inline { used: 0, output }, failed: None }
    }

    pub(crate) fn owned(output: write::Staged<&'a mut Vec<u8>, usize>) -> Self {
        Self { target: Target::Owned(output), failed: None }
    }

    pub(crate) fn finish(self) -> Result<(), WriteError> {
        match self.target {
            Target::Inline { used, mut output } => {
                Self::check(output.as_mut().len(), usize::from(used), self.failed)?;
                output.commit();
                Ok(())
            }
            Target::Owned(output) => {
                Self::check(output.capacity(), output.len(), self.failed)?;
                output.commit();
                Ok(())
            }
        }
    }

    fn check(
        expected: usize,
        actual: usize,
        failed: Option<NonZero<usize>>,
    ) -> Result<(), WriteError> {
        if let Some(added) = failed {
            return Err(WriteError::Write {
                expected,
                written: actual,
                additional: added.get(),
            });
        }
        if actual != expected {
            return Err(WriteError::Length { expected, actual });
        }
        Ok(())
    }

    fn write_prefix(&mut self, bytes: &[u8]) {
        if self.failed.is_some() {
            return;
        }
        let len = self.target.remaining().min(bytes.len());
        self.write(&bytes[..len]);
        if len < bytes.len() {
            self.failed = Some(NonZero::<usize>::MIN);
        }
    }

    fn write(&mut self, bytes: &[u8]) {
        if self.failed.is_some() {
            return;
        }
        if let Err(error) = self.target.write(bytes) {
            self.failed = Some(error.into_parts().0);
        }
    }
}

impl Extend<u8> for Writer<'_> {
    fn extend<T: IntoIterator<Item = u8>>(&mut self, iter: T) {
        for byte in iter {
            self.write(slice::from_ref(&byte));
        }
    }
}

impl<'a> Extend<&'a [u8]> for Writer<'_> {
    fn extend<T: IntoIterator<Item = &'a [u8]>>(&mut self, iter: T) {
        for bytes in iter {
            self.write_prefix(bytes);
        }
    }
}

impl Sink for Writer<'_> {
    type Error = convert::Infallible;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        self.write(bytes);
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        for slice in slices {
            self.write(slice);
        }
        Ok(())
    }
}

const _: () = assert!(size_of::<Writer<'_>>() == 5 * size_of::<usize>());
