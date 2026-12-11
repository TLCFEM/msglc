//  Copyright (C) 2026 Theodore Chang
//
//  This program is free software: you can redistribute it and/or modify
//  it under the terms of the GNU General Public License as published by
//  the Free Software Foundation, either version 3 of the License, or
//  (at your option) any later version.
//
//  This program is distributed in the hope that it will be useful,
//  but WITHOUT ANY WARRANTY; without even the implied warranty of
//  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
//  GNU General Public License for more details.
//
//  You should have received a copy of the GNU General Public License
//  along with this program.  If not, see <http://www.gnu.org/licenses/>.

use crate::utility::{
    HEADER_FIELD_LEN, HEADER_TOTAL_LEN, LazyContainer, LazyTOC, build_array_tree, build_tree,
    map_to_deque, to_py, unsupported_type,
};
use minicbor::Encoder;
use minicbor::data::Int;
use minicbor::encode::Write as CBORWrite;
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBytes, PyDict, PyList, PySet, PyTuple};
use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufWriter, Seek, Write};

fn write_primitive(obj: &Bound<'_, PyAny>, out: &mut Encoder<LazyBuffer>) -> PyResult<()> {
    if obj.is_none() {
        out.null().map_err(to_py)?;
    } else if let Ok(value) = obj.cast::<pyo3::types::PyBool>() {
        out.bool(value.is_true()).map_err(to_py)?;
    } else if let Ok(value) = obj.cast::<pyo3::types::PyFloat>() {
        let v = value.value();
        if v.is_nan() {
            out.writer_mut()
                .write_all(&[0xf9, 0x7e, 0x00])
                .map_err(to_py)?;
        } else if v == f64::INFINITY {
            out.writer_mut()
                .write_all(&[0xf9, 0x7c, 0x00])
                .map_err(to_py)?;
        } else if v == f64::NEG_INFINITY {
            out.writer_mut()
                .write_all(&[0xf9, 0xfc, 0x00])
                .map_err(to_py)?;
        } else {
            out.f64(v).map_err(to_py)?;
        }
    } else if obj.is_instance_of::<pyo3::types::PyInt>() {
        if let Ok(value) = obj.extract::<i64>() {
            out.int(Int::from(value)).map_err(to_py)?;
        } else if let Ok(value) = obj.extract::<u64>() {
            out.int(Int::from(value)).map_err(to_py)?;
        } else {
            return Err(unsupported_type());
        }
    } else if let Ok(value) = obj.cast::<PyBytes>() {
        out.bytes(value.as_bytes()).map_err(to_py)?;
    } else if let Ok(value) = obj.cast::<pyo3::types::PyByteArray>() {
        let bytes = value.to_vec();
        out.bytes(&bytes).map_err(to_py)?;
    } else if let Ok(value) = obj.cast::<pyo3::types::PyString>() {
        out.str(value.to_str()?).map_err(to_py)?;
    } else {
        return Err(unsupported_type());
    }

    Ok(())
}

impl LazyTOC {
    fn encode_cbor(&self, py: Python<'_>, out: &mut Encoder<LazyBuffer>) -> PyResult<()> {
        match self {
            LazyTOC::Leaf { pos } => {
                out.map(1).map_err(to_py)?;
                out.str("p").map_err(to_py)?;
                out.array(2).map_err(to_py)?;
                out.int(Int::from(pos[0])).map_err(to_py)?;
                out.int(Int::from(pos[1])).map_err(to_py)?;
            }
            LazyTOC::Blocked { blocks } => {
                out.map(1).map_err(to_py)?;
                out.str("p").map_err(to_py)?;
                out.array(blocks.len() as u64).map_err(to_py)?;
                for &(count, start, end) in blocks {
                    out.array(3).map_err(to_py)?;
                    out.int(Int::from(count)).map_err(to_py)?;
                    out.int(Int::from(start)).map_err(to_py)?;
                    out.int(Int::from(end)).map_err(to_py)?;
                }
            }
            LazyTOC::Normal { pos, container } => {
                out.map(2).map_err(to_py)?;
                out.str("p").map_err(to_py)?;
                out.array(2).map_err(to_py)?;
                out.int(Int::from(pos[0])).map_err(to_py)?;
                out.int(Int::from(pos[1])).map_err(to_py)?;
                out.str("t").map_err(to_py)?;
                match container {
                    LazyContainer::Map(items) => {
                        out.map(items.len() as u64).map_err(to_py)?;
                        for (key, child) in items {
                            write_primitive(key.bind(py), out)?;
                            child.encode_cbor(py, out)?;
                        }
                    }
                    LazyContainer::Array(items) => {
                        out.array(items.len() as u64).map_err(to_py)?;
                        for child in items {
                            child.encode_cbor(py, out)?;
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

struct LazyBuffer {
    buffer: BufWriter<File>,
    current_pos: u64, // do not use `stream_position` to reduce syscalls
    initial_pos: u64, // always len(magic) + 20
}

impl LazyBuffer {
    fn new(buffer: BufWriter<File>, initial_pos: u64) -> std::io::Result<Self> {
        Ok(Self {
            buffer,
            current_pos: 0,
            initial_pos,
        })
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.buffer.flush()
    }

    fn seek(&mut self, in_pos: std::io::SeekFrom) -> std::io::Result<u64> {
        let pos = self.buffer.seek(in_pos)?;
        self.current_pos = pos;
        Ok(pos)
    }
}

impl CBORWrite for LazyBuffer {
    type Error = std::io::Error;

    fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        self.current_pos += data.len() as u64;
        self.buffer.write_all(data)?;
        Ok(())
    }
}

struct LazyWriter<'py> {
    encoder: Encoder<LazyBuffer>,
    ndarray_type: Option<Bound<'py, PyAny>>,
    trivial_size: u64,
    small_obj_threshold: u64,
    numpy_encoder: bool,
    enable_custom_container: bool,
    has_set: bool,
    has_tuple: bool,
    has_numpy: bool,
    lazy_reader_t: Bound<'py, PyAny>,
    lazy_list_t: Bound<'py, PyAny>,
    lazy_dict_t: Bound<'py, PyAny>,
}

impl<'py> LazyWriter<'py> {
    fn new(py: Python<'py>, path: &str, magic_len: usize) -> PyResult<Self> {
        let config = py.import("msglc.config")?.getattr("config")?;
        let msglc_lib = py.import("msglc.reader")?;

        Ok(Self {
            encoder: Encoder::new(
                LazyBuffer::new(
                    BufWriter::with_capacity(
                        config.getattr("write_buffer_size")?.extract()?,
                        File::create(path).map_err(to_py)?,
                    ),
                    (magic_len + HEADER_TOTAL_LEN) as u64,
                )
                .map_err(to_py)?,
            ),
            ndarray_type: py
                .import("numpy")
                .ok()
                .and_then(|m| m.getattr("ndarray").ok()),
            trivial_size: config.getattr("trivial_size")?.extract()?,
            small_obj_threshold: config
                .getattr("small_obj_optimization_threshold")?
                .extract()?,
            numpy_encoder: config.getattr("numpy_encoder")?.extract()?,
            enable_custom_container: config.getattr("enable_custom_container")?.extract()?,
            has_set: config.getattr("has_set")?.extract()?,
            has_tuple: config.getattr("has_tuple")?.extract()?,
            has_numpy: config.getattr("has_numpy")?.extract()?,
            lazy_reader_t: msglc_lib.getattr("LazyReader")?,
            lazy_list_t: msglc_lib.getattr("LazyList")?,
            lazy_dict_t: msglc_lib.getattr("LazyDict")?,
        })
    }

    fn writer(&self) -> &LazyBuffer {
        self.encoder.writer()
    }

    fn writer_mut(&mut self) -> &mut LazyBuffer {
        self.encoder.writer_mut()
    }

    // this method shall only be called when packing the data
    fn offset(&self) -> PyResult<u64> {
        if self.writer().current_pos < self.writer().initial_pos {
            return Err(PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                "Buffer position is before the initial position.",
            ));
        }

        Ok(self.writer().current_pos - self.writer().initial_pos)
    }

    fn try_pack_numpy(&mut self, obj: &Bound<'py, PyAny>) -> PyResult<Option<LazyTOC>> {
        let Some(ndarray_type) = &self.ndarray_type else {
            return Ok(None);
        };

        if !obj.is_instance(ndarray_type)? {
            return Ok(None);
        }

        if !self.numpy_encoder {
            let value = obj.call_method0("tolist")?;
            return self.pack(value.as_any()).map(Some);
        }

        let start_pos = self.offset()?;
        let bytes = obj.call_method0("dumps")?.cast_into::<PyBytes>()?;
        self.encoder.bytes(bytes.as_bytes()).map_err(to_py)?;

        Ok(Some(LazyTOC::Leaf {
            pos: [start_pos, self.offset()?],
        }))
    }

    fn pack_map(&mut self, value: &Bound<'py, PyDict>) -> PyResult<LazyTOC> {
        let start_pos = self.offset()?;
        let mut all_trivial = true;
        let mut items = Vec::with_capacity(value.len());

        self.encoder.map(value.len() as u64).map_err(to_py)?;

        for (k, v) in value.iter() {
            write_primitive(&k, &mut self.encoder)?;
            let node = self.pack(&v)?;
            if all_trivial && !node.is_trivial(self.trivial_size) {
                all_trivial = false;
            }
            items.push((k.unbind(), node));
        }

        Ok(build_tree(
            start_pos,
            self.offset()?,
            all_trivial,
            LazyContainer::Map(items),
            self.small_obj_threshold,
        ))
    }

    fn pack_array(
        &mut self,
        iter: impl Iterator<Item = Bound<'py, PyAny>>,
        len: usize,
    ) -> PyResult<LazyTOC> {
        let start_pos = self.offset()?;
        let mut starts: Vec<u64> = Vec::with_capacity(len);
        let mut non_trivial: Vec<(usize, LazyTOC)> = Vec::new();

        self.encoder.array(len as u64).map_err(to_py)?;

        for (index, item) in iter.enumerate() {
            starts.push(self.offset()?);
            let node = self.pack(&item)?;
            if !node.is_trivial(self.trivial_size) {
                non_trivial.push((index, node));
            }
        }

        Ok(build_array_tree(
            start_pos,
            self.offset()?,
            &starts,
            non_trivial,
            self.small_obj_threshold,
        ))
    }

    fn pack_map_deque(
        &mut self,
        mut deque: VecDeque<(Bound<'py, PyAny>, Bound<'py, PyAny>)>,
    ) -> PyResult<LazyTOC> {
        let len = deque.len();
        let start_pos = self.offset()?;
        let mut all_trivial = true;
        let mut items = Vec::with_capacity(len);

        self.encoder.map(len as u64).map_err(to_py)?;

        while let Some((k, v)) = deque.pop_front() {
            write_primitive(&k, &mut self.encoder)?;
            let node = self.pack(&v)?;
            if all_trivial && !node.is_trivial(self.trivial_size) {
                all_trivial = false;
            }
            items.push((k.unbind(), node));
        }

        Ok(build_tree(
            start_pos,
            self.offset()?,
            all_trivial,
            LazyContainer::Map(items),
            self.small_obj_threshold,
        ))
    }

    fn pack_array_deque(&mut self, mut deque: VecDeque<Bound<'py, PyAny>>) -> PyResult<LazyTOC> {
        let len = deque.len();
        let start_pos = self.offset()?;
        let mut starts: Vec<u64> = Vec::with_capacity(len);
        let mut non_trivial: Vec<(usize, LazyTOC)> = Vec::new();

        self.encoder.array(len as u64).map_err(to_py)?;

        for index in 0..len {
            let item = deque.pop_front().unwrap();
            starts.push(self.offset()?);
            let node = self.pack(&item)?;
            if !node.is_trivial(self.trivial_size) {
                non_trivial.push((index, node));
            }
        }

        Ok(build_array_tree(
            start_pos,
            self.offset()?,
            &starts,
            non_trivial,
            self.small_obj_threshold,
        ))
    }

    fn pack(&mut self, obj: &Bound<'py, PyAny>) -> PyResult<LazyTOC> {
        if obj.is_exact_instance_of::<PyDict>() {
            return self.pack_map(obj.cast::<PyDict>()?);
        }
        if obj.is_exact_instance_of::<PyList>() {
            let value = obj.cast::<PyList>()?;
            return self.pack_array(value.iter(), value.len());
        }
        if (self.enable_custom_container || self.has_numpy)
            && (obj.is_none()
                || obj.is_exact_instance_of::<pyo3::types::PyBool>()
                || obj.is_exact_instance_of::<pyo3::types::PyFloat>()
                || obj.is_exact_instance_of::<pyo3::types::PyInt>()
                || obj.is_exact_instance_of::<pyo3::types::PyString>()
                || obj.is_exact_instance_of::<PyBytes>())
        {
            let start_pos = self.offset()?;
            write_primitive(obj, &mut self.encoder)?;
            return Ok(LazyTOC::Leaf {
                pos: [start_pos, self.offset()?],
            });
        }
        if self.enable_custom_container {
            if obj.is_instance(&self.lazy_reader_t)? {
                return self.pack(&obj.call_method0("unwrap")?);
            }
            // handle custom classes
            // !!! must support standard `.items()` method
            if obj.is_instance_of::<PyDict>() || obj.is_instance(&self.lazy_dict_t)? {
                return self.pack_map_deque(map_to_deque(obj)?);
            }
            // handle custom classes
            // !!! must support iterator protocol
            if obj.is_instance_of::<PyList>() || obj.is_instance(&self.lazy_list_t)? {
                return self.pack_array_deque(obj.try_iter()?.collect::<PyResult<VecDeque<_>>>()?);
            }
        }
        if self.has_tuple
            && let Ok(value) = obj.cast::<PyTuple>()
        {
            return self.pack_array(value.iter(), value.len());
        }
        if self.has_set
            && let Ok(value) = obj.cast::<PySet>()
        {
            let mut items: Vec<Bound<'py, PyAny>> = value.iter().collect();
            items.sort_by(|a, b| a.compare(b).unwrap_or(std::cmp::Ordering::Equal));
            let length = items.len();
            return self.pack_array(items.into_iter(), length);
        }
        if self.has_numpy
            && let Some(node) = self.try_pack_numpy(obj)?
        {
            return Ok(node);
        }

        let start_pos = self.offset()?;

        write_primitive(obj, &mut self.encoder)?;

        Ok(LazyTOC::Leaf {
            pos: [start_pos, self.offset()?],
        })
    }
}

fn encode_header(value: u64) -> PyResult<[u8; HEADER_FIELD_LEN]> {
    let mut encoded = [0u8; HEADER_FIELD_LEN];
    minicbor::encode(value, encoded.as_mut()).map_err(to_py)?;
    Ok(encoded)
}

#[pyfunction]
pub fn dump_rust_impl_cbor(py: Python<'_>, path: String, obj: Bound<'_, PyAny>) -> PyResult<()> {
    let magic: Vec<u8> = py
        .import("msglc.writer")?
        .getattr("LazyWriter")?
        .getattr("magic")?
        .extract()?;
    let header_pos = std::io::SeekFrom::Start(magic.len() as u64);

    let mut writer = LazyWriter::new(py, &path, magic.len())?;
    writer.writer_mut().write_all(&magic).map_err(to_py)?;
    writer
        .writer_mut()
        .write_all(&[0u8; HEADER_TOTAL_LEN])
        .map_err(to_py)?;

    let toc = writer.pack(&obj)?;
    let toc_start_pos = writer.offset()?;
    toc.encode_cbor(py, &mut writer.encoder)?;
    let toc_end_pos = writer.offset()?;

    writer.writer_mut().seek(header_pos).map_err(to_py)?;
    let toc_start = encode_header(toc_start_pos)?;
    let toc_size = encode_header(toc_end_pos - toc_start_pos)?;
    writer.writer_mut().write_all(&toc_start).map_err(to_py)?;
    writer.writer_mut().write_all(&toc_size).map_err(to_py)?;
    writer.writer_mut().flush().map_err(to_py)?;

    Ok(())
}
