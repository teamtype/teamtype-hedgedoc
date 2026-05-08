// SPDX-FileCopyrightText: 2026 blinry <mail@blinry.org>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

use anyhow::{Result, bail};
use async_trait::async_trait;
use futures_util::future::BoxFuture;
use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use regex::Regex;
use reqwest::cookie::{CookieStore, Jar};
use rust_socketio as socketio4;
use rust_socketio_v2 as socketio2;
use serde_json::json;
use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::marker::PhantomData;
use std::sync::Arc;
use teamtype::{
    editor_protocol::{
        EditorProtocolMessageFromEditor, EditorProtocolMessageToEditor, IncomingMessage,
        JSONRPCResponse, OutgoingMessage,
    },
    types::CursorState,
};
use teamtype::{
    ot::OTServer,
    path::RelativePath,
    types::{ComponentMessage, Position, Range, RevisionedEditorTextDelta, TextDelta, TextOp},
};
use tokio::io::AsyncReadExt;
use tokio::sync::Mutex;
use tokio::sync::mpsc;

use crate::utf16::{
    TextDelta16, try_from_utf16_offset, try_pos_from_utf16_offset, try_pos_to_utf16_offset,
    try_to_utf16_offset,
};

mod utf16;

trait Pipe<InputFromIO, InputToIO, OutputFromIO, OutputToIO> {
    fn handle_input_from_io(&mut self, message: InputFromIO);
    fn handle_input_to_io(&mut self, message: InputToIO);
    fn poll_transmit_from_io(&mut self) -> Option<OutputFromIO>;
    fn poll_transmit_to_io(&mut self) -> Option<OutputToIO>;
}

struct Glue<A, B, InputFromIO, InputToIO, InputToA, OutputFromIO, OutputToIO, OutputFromA>
where
    A: Pipe<InputFromIO, InputToA, OutputFromA, OutputToIO>,
    B: Pipe<OutputFromA, InputToIO, OutputFromIO, InputToA>,
{
    a: A,
    b: B,
    _marker: PhantomData<(
        InputFromIO,
        InputToIO,
        InputToA,
        OutputFromIO,
        OutputToIO,
        OutputFromA,
    )>,
}

impl<A, B, InputFromIO, InputToIO, InputToA, OutputFromIO, OutputToIO, OutputFromA>
    Glue<A, B, InputFromIO, InputToIO, InputToA, OutputFromIO, OutputToIO, OutputFromA>
where
    A: Pipe<InputFromIO, InputToA, OutputFromA, OutputToIO>,
    B: Pipe<OutputFromA, InputToIO, OutputFromIO, InputToA>,
{
    fn new(a: A, b: B) -> Self {
        Self {
            a,
            b,
            _marker: PhantomData,
        }
    }
}

impl<A, B, InputFromIO, InputToIO, InputToA, OutputFromIO, OutputToIO, OutputFromA>
    Pipe<InputFromIO, InputToIO, OutputFromIO, OutputToIO>
    for Glue<A, B, InputFromIO, InputToIO, InputToA, OutputFromIO, OutputToIO, OutputFromA>
where
    A: Pipe<InputFromIO, InputToA, OutputFromA, OutputToIO>,
    B: Pipe<OutputFromA, InputToIO, OutputFromIO, InputToA>,
{
    fn handle_input_from_io(&mut self, message: InputFromIO) {
        self.a.handle_input_from_io(message);
    }
    fn handle_input_to_io(&mut self, message: InputToIO) {
        self.b.handle_input_to_io(message);
    }
    fn poll_transmit_from_io(&mut self) -> Option<OutputFromIO> {
        while let Some(message) = self.a.poll_transmit_from_io() {
            self.b.handle_input_from_io(message);
        }
        self.b.poll_transmit_from_io()
    }

    fn poll_transmit_to_io(&mut self) -> Option<OutputToIO> {
        while let Some(message) = self.b.poll_transmit_to_io() {
            self.a.handle_input_to_io(message);
        }
        self.a.poll_transmit_to_io()
    }
}

macro_rules! glue {
     ( $a:expr, $b:expr $(, $more:expr )* $(,)? ) => {
        {
            let pipe = Glue::new($a, $b);
            $(
                let pipe = Glue::new(pipe, $more);
            )*
            pipe
        }
    };
}

struct Flip<A, InputFromIO, InputToIO, OutputFromIO, OutputToIO>
where
    A: Pipe<InputToIO, InputFromIO, OutputToIO, OutputFromIO>,
{
    pipe: A,
    _marker: PhantomData<(InputFromIO, InputToIO, OutputFromIO, OutputToIO)>,
}

impl<A, InputFromIO, InputToIO, OutputFromIO, OutputToIO>
    Flip<A, InputFromIO, InputToIO, OutputFromIO, OutputToIO>
where
    A: Pipe<InputToIO, InputFromIO, OutputToIO, OutputFromIO>,
{
    fn new(pipe: A) -> Self {
        Self {
            pipe,
            _marker: PhantomData,
        }
    }
}

impl<A, InputFromIO, InputToIO, OutputFromIO, OutputToIO>
    Pipe<InputFromIO, InputToIO, OutputFromIO, OutputToIO>
    for Flip<A, InputFromIO, InputToIO, OutputFromIO, OutputToIO>
where
    A: Pipe<InputToIO, InputFromIO, OutputToIO, OutputFromIO>,
{
    fn handle_input_from_io(&mut self, message: InputFromIO) {
        self.pipe.handle_input_to_io(message);
    }
    fn handle_input_to_io(&mut self, message: InputToIO) {
        self.pipe.handle_input_from_io(message);
    }
    fn poll_transmit_from_io(&mut self) -> Option<OutputFromIO> {
        self.pipe.poll_transmit_to_io()
    }
    fn poll_transmit_to_io(&mut self) -> Option<OutputToIO> {
        self.pipe.poll_transmit_from_io()
    }
}

struct Log<Forward, Backward> {
    buffered_transmits_from_io: VecDeque<Forward>,
    buffered_transmits_to_io: VecDeque<Backward>,
    file: std::fs::File,
}

impl<Forward, Backward> Log<Forward, Backward> {
    #[allow(unused)]
    fn new(file_path: &str) -> Self {
        Self {
            buffered_transmits_from_io: VecDeque::new(),
            buffered_transmits_to_io: VecDeque::new(),
            file: std::fs::OpenOptions::new()
                .append(true)
                .create(true)
                .open(file_path)
                .expect("Unable to open log file"),
        }
    }
}

impl<Forward, Backward> Pipe<Forward, Backward, Forward, Backward> for Log<Forward, Backward>
where
    Forward: std::fmt::Debug,
    Backward: std::fmt::Debug,
{
    fn handle_input_from_io(&mut self, message: Forward) {
        self.file
            .write_all(format!(">> {message:?}\n").as_bytes())
            .expect("Should be able to write to log file");
        self.file
            .flush()
            .expect("Should be able to flush the log file");
        self.buffered_transmits_from_io.push_back(message);
    }
    fn handle_input_to_io(&mut self, message: Backward) {
        self.file
            .write_all(format!("<< {message:?}\n").as_bytes())
            .expect("Should be able to write to log file");
        self.file
            .flush()
            .expect("Should be able to flush the log file");
        self.buffered_transmits_to_io.push_back(message);
    }
    fn poll_transmit_from_io(&mut self) -> Option<Forward> {
        self.buffered_transmits_from_io.pop_front()
    }
    fn poll_transmit_to_io(&mut self) -> Option<Backward> {
        self.buffered_transmits_to_io.pop_front()
    }
}

//////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
struct ContentLengthCodec {
    input_from_io: String,
    input_to_io: String,
}

impl Pipe<String, String, String, String> for ContentLengthCodec {
    fn handle_input_from_io(&mut self, message: String) {
        self.input_from_io.push_str(&message);
    }
    fn handle_input_to_io(&mut self, message: String) {
        let content_length = message.len();
        let string = format!("Content-Length: {content_length}\r\n\r\n");
        self.input_to_io.push_str(&string);
        self.input_to_io.push_str(&message);
    }
    fn poll_transmit_to_io(&mut self) -> Option<String> {
        if self.input_to_io.is_empty() {
            None
        } else {
            Some(self.input_to_io.drain(..).collect())
        }
    }
    fn poll_transmit_from_io(&mut self) -> Option<String> {
        // Find the position of the Content-Length header.
        let content_length_header = b"Content-Length: ";
        let content_length_header_len = content_length_header.len();
        let start_of_header = self
            .input_from_io
            .as_bytes()
            .windows(content_length_header_len)
            .position(|window| window == content_length_header)?;

        // Find the end of the line after that.
        let position_of_rnrn = self.input_from_io.as_bytes()
            [start_of_header + content_length_header.len()..]
            .windows(4)
            .position(|window| window == b"\r\n\r\n");
        let (end_of_line, end_of_line_bytes) = if let Some(pos) = position_of_rnrn {
            (pos, 4)
        } else {
            let position_of_nn = self.input_from_io.as_bytes()
                [start_of_header + content_length_header.len()..]
                .windows(2)
                .position(|window| window == b"\n\n");
            match position_of_nn {
                Some(pos) => (pos, 2),
                None => return None,
            }
        };

        // Parse the content length.
        let content_length = &self.input_from_io[start_of_header + content_length_header.len()
            ..start_of_header + content_length_header.len() + end_of_line]
            .parse::<usize>()
            .unwrap();
        let content_start =
            start_of_header + content_length_header.len() + end_of_line + end_of_line_bytes;

        // Check if we have enough content.
        if self.input_from_io.len() < content_start + content_length {
            return None;
        }

        // Discard the header.
        self.input_from_io.drain(..content_start);
        // Return the content.
        Some(self.input_from_io.drain(..content_length).collect())
    }
}

/*
#[derive(Default)]
struct BytesToLinesPipe {
    input_from_io: Vec<u8>,
    input_to_io: Vec<String>,
}

impl Pipe<Vec<u8>, String, String, Vec<u8>> for BytesToLinesPipe {
    fn handle_input_from_io(&mut self, message: Vec<u8>) {
        self.input_from_io.extend(message);
    }
    fn handle_input_to_io(&mut self, message: String) {
        self.input_to_io.push(message);
    }
    fn poll_transmit_from_io(&mut self) -> Option<String> {
        if let Some(pos) = self.input_from_io.iter().position(|&x| x == b'\n') {
            let message = self.input_from_io.drain(..pos).collect();
            self.input_from_io.drain(..1);
            Some(String::from_utf8(message).unwrap())
        } else {
            None
        }
    }
    fn poll_transmit_to_io(&mut self) -> Option<Vec<u8>> {
        self.input_to_io.pop().map(|message| {
            let mut bytes = message.into_bytes();
            // append new line
            bytes.push(b'\n');
            bytes
        })
    }
}

#[derive(Default)]
struct LinesCodec {
    input_from_io: String,
    output_to_io: String,
}

impl Pipe<String, String, String, String> for LinesCodec {
    fn handle_input_from_io(&mut self, message: String) {
        self.input_from_io.push_str(&message);
    }
    fn handle_input_to_io(&mut self, message: String) {
        self.output_to_io.push_str(&message);
        self.output_to_io.push('\n');
    }
    fn poll_transmit_from_io(&mut self) -> Option<String> {
        if let Some(pos) = self.input_from_io.find('\n') {
            let message = self.input_from_io.drain(..pos).collect();
            self.input_from_io.drain(..1);
            Some(message)
        } else {
            None
        }
    }
    fn poll_transmit_to_io(&mut self) -> Option<String> {
        if self.output_to_io.is_empty() {
            None
        } else {
            Some(self.output_to_io.drain(..).collect())
        }
    }
}
*/

//////////////////////////////////////////////////////////////////////////////////////////////////

async fn get_cookie_and_version(url: &str) -> Result<(String, String)> {
    let cookie_jar = Arc::new(Jar::default());

    let client = reqwest::Client::builder()
        .cookie_store(true)
        .cookie_provider(cookie_jar.clone())
        // Without a user agent, some servers return a HTTP 503.
        .user_agent("teamtype-hedgedoc")
        .build()?;

    let response = client.get(url).send().await?;

    if !response.status().is_success() {
        bail!(format!("Failed to fetch URL: {}", response.status()));
    }

    let Some(cookies) = cookie_jar.cookies(&url.parse()?) else {
        bail!("No cookies found.")
    };

    let cookies = cookies.to_str()?.to_string();

    let text = response.text().await?;

    let re = Regex::new("https://github.com/hedgedoc/hedgedoc/tree/([^\"]*)").unwrap();
    let Some(captures) = re.captures(&text) else {
        bail!("Hedgedoc version not found");
    };

    let version = captures[1].to_string();

    Ok((cookies, version))
}

#[derive(Default)]
enum OTState {
    #[default]
    // No pending operartion that we have sent to the server.
    Synchronized,
    // There's one operation that we have sent to the server.
    // We're still waiting for an acklowledgement.
    AwaitingConfirm,
}

#[derive(Default)]
struct TwoSidedOT {
    state: OTState,
    // Content that we think the client has.
    content: String,
    // Content before applying our buffer, used for UTF-16 transformation.
    content_before_buffer: String,
    // Last revision acked by the server.
    revision: u64,
    // Has been sent to the server, but hasn't been acknowledged yet.
    outstanding: TextDelta,
    buffer: TextDelta,
}

impl TwoSidedOT {
    fn set_content(&mut self, content: &str) {
        self.content = content.to_string();
        self.content_before_buffer = content.to_string();
    }

    // The client makes an edit.
    // Returns the delta to send to the server, if any
    fn apply_client(&mut self, delta: TextDelta) -> Option<TextDelta16> {
        match self.state {
            OTState::Synchronized => {
                self.state = OTState::AwaitingConfirm;
                self.outstanding = delta.clone();
                let delta16 = TextDelta16::try_from_32(&delta, &self.content).unwrap();

                self.content = OTServer::force_apply(&self.content, delta.clone().into());
                self.content_before_buffer = self.content.clone();

                Some(delta16)
            }
            OTState::AwaitingConfirm => {
                self.buffer = self.buffer.clone().compose(delta.clone());

                self.content = OTServer::force_apply(&self.content, delta.clone().into());

                None
            }
        }
    }

    // The server sends us an edit.
    // Returns the delta to apply to the document.
    fn apply_server(&mut self, delta16: TextDelta16, revision: u64) -> TextDelta {
        if revision != self.revision + 1 {
            panic!("Unexpected revision");
        }
        self.revision = revision;

        match self.state {
            OTState::Synchronized => {
                let delta = delta16.try_to_32(&self.content).unwrap();
                self.content = OTServer::force_apply(&self.content, delta.clone().into());
                self.content_before_buffer = self.content.clone();
                delta
            }
            OTState::AwaitingConfirm => {
                let ops = vec![self.outstanding.clone().into(), self.buffer.clone().into()];

                //
                //                   /\
                //          delta   /  \  outstanding
                //                 /    \
                //                 \    /\
                //  outstanding'    \  *  \   buffer      (* = delta3)
                //                   \/    \
                //                    \    /
                //         buffer'     \  /  delta2
                //                      \/
                //

                // delta16 is based on the current content!
                let delta = delta16.try_to_32(&self.content).unwrap();

                let (delta2, ops) =
                    teamtype::ot::transform_through_operations(delta.clone().into(), &ops);

                assert_eq!(ops.len(), 2);
                self.outstanding = ops[0].clone().into();
                self.buffer = ops[1].clone().into();

                self.content = OTServer::force_apply(&self.content, delta2.clone());

                // Transform content_before_buffer.
                let (delta3, _) = teamtype::ot::transform_through_operations(
                    delta.into(),
                    &[self.outstanding.clone().into()],
                );
                self.content_before_buffer =
                    OTServer::force_apply(&self.content_before_buffer, delta3.clone());

                delta2.into()
            }
        }
    }

    // The server acknowledges an edit from us.
    // Returns the delta to send to the server, if any.
    fn server_ack(&mut self, revision: u64) -> Option<TextDelta16> {
        match self.state {
            OTState::Synchronized => {
                panic!("Nothing to ack");
            }
            OTState::AwaitingConfirm => {
                if revision != self.revision + 1 {
                    panic!("Unexpected ack");
                }

                self.revision = revision;

                if is_empty(&self.buffer) {
                    self.state = OTState::Synchronized;
                    self.outstanding = TextDelta::default();
                    None
                } else {
                    // Before: A (=outstanding) -> (content_before_buffer) -> B (=buffer)
                    // After: B (=outstanding) -> (content_before_buffer) / buffer is empty
                    self.content_before_buffer = OTServer::force_apply(
                        &self.content_before_buffer,
                        self.buffer.clone().into(),
                    );

                    let buffer = self.buffer.clone();
                    self.outstanding = self.buffer.clone();
                    self.buffer = TextDelta::default();

                    let buffer16 =
                        TextDelta16::try_from_32(&buffer, &self.content_before_buffer).unwrap();

                    Some(buffer16)
                }
            }
        }
    }
}

fn get_nth_line(s: &str, n: usize) -> Option<&str> {
    s.split("\n").nth(n)
}

#[derive(Default)]
struct HedgedocBinding {
    ot: TwoSidedOT,
    buffered_transmits_to_hedgedoc: VecDeque<(String, Payload)>,
    buffered_transmits_to_editor: VecDeque<ComponentMessage>,
}

impl Pipe<(String, Payload), ComponentMessage, ComponentMessage, (String, Payload)>
    for HedgedocBinding
{
    fn poll_transmit_to_io(&mut self) -> Option<(String, Payload)> {
        self.buffered_transmits_to_hedgedoc.pop_front()
    }
    fn poll_transmit_from_io(&mut self) -> Option<ComponentMessage> {
        self.buffered_transmits_to_editor.pop_front()
    }
    fn handle_input_from_io(&mut self, (event, data): (String, Payload)) {
        match event.as_str() {
            "operation" => {
                // TODO: Move this conversion to types.rs.
                let mut delta16 = TextDelta16::default();
                for component in data[2].as_array().unwrap() {
                    match component {
                        serde_json::Value::Number(n) => {
                            let n = n.as_i64().unwrap();
                            if n > 0 {
                                delta16.retain(n as usize);
                            } else {
                                delta16.delete((-n) as usize);
                            }
                        }
                        serde_json::Value::String(s) => {
                            delta16.insert(s);
                        }
                        _ => {
                            panic!("unexpected component");
                        }
                    }
                }

                let revision = data[1].as_u64().unwrap();
                let delta_to_document = self.ot.apply_server(delta16, revision);

                let message = ComponentMessage::Edit {
                    file_path: RelativePath::new("file"),
                    delta: delta_to_document,
                };
                self.buffered_transmits_to_editor.push_back(message);
            }
            "doc" => {
                let map = data[0].as_object().unwrap();
                if let Some(str) = map.get("str") {
                    let content = str.as_str().unwrap();
                    let open = ComponentMessage::Open {
                        file_path: RelativePath::new("file"),
                        content: content.to_string(),
                    };
                    self.buffered_transmits_to_editor.push_back(open);
                    self.ot.set_content(&content);
                }
                if let Some(n) = map.get("revision") {
                    self.ot.revision = n.as_u64().unwrap();
                }
            }
            "cursor activity" => {
                let map = data[0].as_object().unwrap();

                let name = map.get("name").unwrap().as_str().unwrap();
                let id = map.get("id").unwrap().as_str().unwrap();

                // parse the format
                let cursor = map.get("cursor").unwrap().as_object().unwrap();
                let line = cursor.get("line").unwrap().as_u64().unwrap() as usize;
                let ch_utf16 = cursor.get("ch").unwrap().as_u64().unwrap() as usize;

                let content = get_nth_line(&self.ot.content, line).unwrap();
                let ch_utf32 = try_from_utf16_offset(ch_utf16, content).unwrap();

                let range = Range {
                    start: Position {
                        line,
                        character: ch_utf32,
                    },
                    end: Position {
                        line,
                        character: ch_utf32,
                    },
                };

                let message = ComponentMessage::Cursor {
                    cursor_id: id.to_string(),
                    cursor_state: CursorState {
                        name: Some(name.to_string()),
                        file_path: RelativePath::new("file"),
                        ranges: vec![range],
                    },
                };
                self.buffered_transmits_to_editor.push_back(message);
            }
            "selection" => {
                let id = data[0].as_str().unwrap().to_string() + "-selection";

                let ranges = if let Some(map) = data[1].as_object() {
                    let ranges = map.get("ranges").unwrap().as_array().unwrap();

                    ranges
                        .iter()
                        .map(|range| {
                            let anchor = range.get("anchor").unwrap().as_u64().unwrap() as usize;
                            let head = range.get("head").unwrap().as_u64().unwrap() as usize;

                            // In "Vim" mode, Hedgedoc can send cursor positions "inside" of
                            // UTF-16 pairs. Ignore these if the conversion doesn't work.
                            let anchor_row_col =
                                try_pos_from_utf16_offset(anchor, &self.ot.content).unwrap();
                            let head_row_col =
                                try_pos_from_utf16_offset(head, &self.ot.content).unwrap();

                            Range {
                                start: anchor_row_col,
                                end: head_row_col,
                            }
                        })
                        .collect()
                } else {
                    vec![]
                };

                let message = ComponentMessage::Cursor {
                    cursor_id: id,
                    cursor_state: CursorState {
                        name: Some("".to_string()),
                        file_path: RelativePath::new("file"),
                        ranges,
                    },
                };
                self.buffered_transmits_to_editor.push_back(message);
            }
            "ack" => {
                let revision = data[0].as_u64().unwrap();
                let delta_to_server_maybe = self.ot.server_ack(revision);

                if let Some(delta) = delta_to_server_maybe {
                    self.send_to_hedgedoc(&delta);
                }
            }
            _ => {
                todo!();
            }
        }
    }
    fn handle_input_to_io(&mut self, message: ComponentMessage) {
        match message {
            ComponentMessage::Edit { delta, .. } => {
                let delta_to_server_maybe = self.ot.apply_client(delta);

                if let Some(delta) = delta_to_server_maybe {
                    self.send_to_hedgedoc(&delta);
                }

                // todo: process rev_deltas_for_editor?
            }
            ComponentMessage::Cursor {
                cursor_state: CursorState { ranges, .. },
                ..
            } => {
                let range = ranges[0].clone();
                let pos = range.end;
                let line = get_nth_line(&self.ot.content, pos.line).unwrap();
                let ch_16 = try_to_utf16_offset(pos.character, line).unwrap();

                let message = json!({
                    "line": pos.line as u64,
                    "ch": ch_16,
                    "sticky": "after",
                    "xRel": 3.25, // ???
                });
                self.buffered_transmits_to_hedgedoc
                    .push_back(("cursor activity".to_string(), vec![message]));

                // Send selections.
                let ranges: Vec<_> = ranges
                    .iter()
                    .map(|range| {
                        let start_offset =
                            try_pos_to_utf16_offset(&range.start, &self.ot.content).unwrap();
                        let end_offset =
                            try_pos_to_utf16_offset(&range.end, &self.ot.content).unwrap();
                        json!({"anchor": start_offset, "head": end_offset})
                    })
                    .collect();

                self.buffered_transmits_to_hedgedoc
                    .push_back(("selection".to_string(), vec![json!({"ranges": ranges})]));
            }
            _ => {
                // pass
            }
        }
    }
}

impl HedgedocBinding {
    fn send_to_hedgedoc(&mut self, delta: &TextDelta16) {
        let json_delta = delta_to_json(delta);
        self.buffered_transmits_to_hedgedoc.push_back((
            "operation".to_string(),
            vec![
                json!(self.ot.revision),
                json_delta,
                json!({"ranges": [{"anchor": 0, "head": 0}]}),
            ],
        ));
    }
}

fn is_empty(delta: &TextDelta) -> bool {
    // TODO: Multiple retains?
    matches!(delta.0[..], [] | [TextOp::Retain(_)])
}

fn delta_to_json(delta: &TextDelta16) -> serde_json::Value {
    let mut text = Vec::new();
    for op in &delta.0 {
        match op {
            TextOp::Retain(n) => {
                text.push(json!(n));
            }
            TextOp::Insert(s) => {
                text.push(json!(s));
            }
            TextOp::Delete(n) => {
                text.push(json!(-(*n as i64)));
            }
        }
    }
    serde_json::Value::Array(text)
}

#[derive(Default)]
struct OneSidedOT {
    ot: Option<OTServer>,
    // TODO: Hack, to quickly support single files.
    uri: Option<String>,
    buffered_transmits_to_hedgedoc: VecDeque<ComponentMessage>,
    buffered_transmits_to_editor: VecDeque<EditorProtocolMessageToEditor>,
}

impl
    Pipe<
        EditorProtocolMessageFromEditor,
        ComponentMessage,
        ComponentMessage,
        EditorProtocolMessageToEditor,
    > for OneSidedOT
{
    fn poll_transmit_from_io(&mut self) -> Option<ComponentMessage> {
        self.buffered_transmits_to_hedgedoc.pop_front()
    }
    fn poll_transmit_to_io(&mut self) -> Option<EditorProtocolMessageToEditor> {
        self.buffered_transmits_to_editor.pop_front()
    }
    fn handle_input_from_io(&mut self, message: EditorProtocolMessageFromEditor) {
        match message {
            EditorProtocolMessageFromEditor::Open { content, uri } => {
                self.uri = Some(uri);
                self.ot = Some(OTServer::new(content.clone()));
                self.buffered_transmits_to_hedgedoc
                    .push_back(ComponentMessage::Open {
                        file_path: RelativePath::new("file"),
                        content,
                    });
            }
            EditorProtocolMessageFromEditor::Edit {
                delta, revision, ..
            } => {
                if let Some(ot) = &mut self.ot {
                    let rev_delta = RevisionedEditorTextDelta { revision, delta };
                    let (delta_for_crdt, rev_deltas_for_editor) =
                        ot.apply_editor_operation(rev_delta).unwrap();
                    self.buffered_transmits_to_hedgedoc
                        .push_back(ComponentMessage::Edit {
                            file_path: RelativePath::new("file"),
                            delta: delta_for_crdt,
                        });
                    self.buffered_transmits_to_editor.extend(
                        rev_deltas_for_editor.into_iter().map(|rev_delta| {
                            EditorProtocolMessageToEditor::Edit {
                                uri: self.uri.clone().unwrap(),
                                revision: rev_delta.revision,
                                delta: rev_delta.delta,
                            }
                        }),
                    );
                }
            }
            EditorProtocolMessageFromEditor::Cursor { ranges, .. } => {
                self.buffered_transmits_to_hedgedoc
                    .push_back(ComponentMessage::Cursor {
                        cursor_id: "todo".to_string(),
                        cursor_state: CursorState {
                            name: Some("todo".to_string()),
                            file_path: RelativePath::new("file"),
                            ranges,
                        },
                    });
            }
            EditorProtocolMessageFromEditor::Close { .. } => {
                // todo
            }
        }
    }
    fn handle_input_to_io(&mut self, message: ComponentMessage) {
        match message {
            ComponentMessage::Edit { delta, .. } => {
                if let Some(ot) = &mut self.ot {
                    let rev_delta = ot.apply_crdt_change(&delta).expect("should work");
                    self.buffered_transmits_to_editor.push_back(
                        EditorProtocolMessageToEditor::Edit {
                            uri: self.uri.clone().unwrap(),
                            revision: rev_delta.revision,
                            delta: rev_delta.delta,
                        },
                    );
                }
            }
            ComponentMessage::Cursor {
                cursor_state: CursorState { ranges, name, .. },
                cursor_id,
                ..
            } => {
                self.buffered_transmits_to_editor.push_back(
                    EditorProtocolMessageToEditor::Cursor {
                        ranges,
                        name,
                        userid: cursor_id,
                        uri: self.uri.clone().unwrap(),
                    },
                );
            }
            _ => {
                todo!();
            }
        }
    }
}

#[derive(Default)]
struct AutoAcceptingJsonRpc {
    buffered_transmits_to_hedgedoc: VecDeque<EditorProtocolMessageFromEditor>,
    buffered_transmits_to_editor: VecDeque<String>,
}

impl Pipe<String, EditorProtocolMessageToEditor, EditorProtocolMessageFromEditor, String>
    for AutoAcceptingJsonRpc
{
    fn poll_transmit_from_io(&mut self) -> Option<EditorProtocolMessageFromEditor> {
        self.buffered_transmits_to_hedgedoc.pop_front()
    }
    fn poll_transmit_to_io(&mut self) -> Option<String> {
        self.buffered_transmits_to_editor.pop_front()
    }
    fn handle_input_from_io(&mut self, message: String) {
        let parsed = IncomingMessage::from_jsonrpc(&message).expect("should work");
        let payload = match parsed {
            IncomingMessage::Request { id, payload } => {
                // Auto-acknowledge requests (TODO, might not make sense in other settings)
                let response = JSONRPCResponse::RequestSuccess {
                    id,
                    result: "success".into(),
                };
                self.buffered_transmits_to_editor.push_back(
                    OutgoingMessage::Response(response)
                        .to_jsonrpc()
                        .expect("should work"),
                );
                payload
            }
            IncomingMessage::Notification { payload } => payload,
        };

        self.buffered_transmits_to_hedgedoc.push_back(payload);
    }
    fn handle_input_to_io(&mut self, message: EditorProtocolMessageToEditor) {
        self.buffered_transmits_to_editor.push_back(
            OutgoingMessage::Notification(message)
                .to_jsonrpc()
                .expect("should work"),
        );
    }
}

#[derive(Default)]
struct Truth {
    content: Option<String>,
    buffered_transmits_to_front: VecDeque<ComponentMessage>,
    buffered_transmits_to_back: VecDeque<ComponentMessage>,
}

impl Truth {
    fn handle(
        source: &mut VecDeque<ComponentMessage>,
        other: &mut VecDeque<ComponentMessage>,
        true_content: &mut Option<String>,
        message: &ComponentMessage,
    ) {
        match &message {
            ComponentMessage::Cursor { .. } => {
                // forward
                other.push_back(message.clone());
            }
            ComponentMessage::Edit { delta, .. } => {
                // forward
                other.push_back(message.clone());
                if let Some(true_content_inner) = true_content {
                    *true_content = Some(delta.apply_to(true_content_inner).unwrap());
                }
            }
            ComponentMessage::Open { content, .. } => {
                if let Some(true_content) = true_content {
                    if *true_content == *content {
                        // All good.
                    } else {
                        let chunks = dissimilar::diff(content, true_content);
                        if let [] | [dissimilar::Chunk::Equal(_)] = chunks.as_slice() {
                            // nothing to do
                        }

                        let text_delta: TextDelta = chunks.into();
                        source.push_back(ComponentMessage::Edit {
                            file_path: RelativePath::new("file"),
                            delta: text_delta,
                        });
                    }
                } else {
                    *true_content = Some(content.clone());
                }
            }
            ComponentMessage::Close { .. } => {}
        }
    }
}

impl Pipe<ComponentMessage, ComponentMessage, ComponentMessage, ComponentMessage> for Truth {
    fn poll_transmit_from_io(&mut self) -> Option<ComponentMessage> {
        self.buffered_transmits_to_back.pop_front()
    }
    fn poll_transmit_to_io(&mut self) -> Option<ComponentMessage> {
        self.buffered_transmits_to_front.pop_front()
    }
    fn handle_input_from_io(&mut self, message: ComponentMessage) {
        Self::handle(
            &mut self.buffered_transmits_to_front,
            &mut self.buffered_transmits_to_back,
            &mut self.content,
            &message,
        );
    }
    fn handle_input_to_io(&mut self, message: ComponentMessage) {
        Self::handle(
            &mut self.buffered_transmits_to_back,
            &mut self.buffered_transmits_to_front,
            &mut self.content,
            &message,
        );
    }
}

type Payload = Vec<serde_json::Value>;

#[async_trait]
trait Socket {
    async fn emit(&mut self, event: &str, data: Payload) -> Result<()>;
}

#[async_trait]
impl Socket for socketio4::asynchronous::Client {
    async fn emit(&mut self, event: &str, data: Payload) -> Result<()> {
        Ok(socketio4::asynchronous::Client::emit(&self, event, data).await?)
    }
}

#[async_trait]
impl Socket for socketio2::asynchronous::Client {
    async fn emit(&mut self, event: &str, data: Payload) -> Result<()> {
        Ok(socketio2::asynchronous::Client::emit(&self, event, data).await?)
    }
}

fn make_callback_v4(
    tx: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Sender<(String, Payload)>>>,
    operation: &'static str,
) -> impl FnMut(socketio4::Payload, socketio4::asynchronous::Client) -> BoxFuture<'static, ()> {
    let operation = operation.to_string();

    move |payload, _client| {
        let tx = Arc::clone(&tx);
        let operation = operation.clone();

        async move {
            if let socketio4::Payload::Text(payload) = payload {
                let tx = tx.lock().await;
                let _ = tx.send((operation, payload)).await;
            }
        }
        .boxed()
    }
}

fn make_callback_v2(
    tx: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Sender<(String, Payload)>>>,
    operation: &'static str,
) -> impl FnMut(socketio2::Payload, socketio2::asynchronous::Client) -> BoxFuture<'static, ()> {
    let operation = operation.to_string();

    move |payload, _client| {
        let tx = Arc::clone(&tx);
        let operation = operation.clone();

        async move {
            if let socketio2::Payload::Text(payload) = payload {
                let tx = tx.lock().await;
                let _ = tx.send((operation, payload)).await;
            }
        }
        .boxed()
    }
}

async fn create_socket(hedgedoc_url: &str) -> (Box<dyn Socket>, mpsc::Receiver<(String, Payload)>) {
    let server = hedgedoc_url
        .split('/')
        .take(3)
        .collect::<Vec<_>>()
        .join("/");
    let note = hedgedoc_url.split('/').nth(3).unwrap();

    let (cookie, version) = get_cookie_and_version(&server)
        .await
        .expect("Failed to get cookie");

    let (tx, rx) = mpsc::channel(32);
    let tx = Arc::new(Mutex::new(tx));

    // HedgeDoc updated their Socket.IO version from 2 to 4 in 2025.
    // The first version to use version 4 is HedgeDoc 1.10.4.
    // Some servers seem to run a Git version, assume it's new enough.
    let uses_socketio_v4 =
        version_compare::compare_to(version, "1.10.4", version_compare::Cmp::Ge).unwrap_or(true);

    let socket: Box<dyn Socket> = if uses_socketio_v4 {
        Box::new(
            socketio4::asynchronous::ClientBuilder::new(format!(
                "{server}/socket.io/?noteId={note}"
            ))
            .transport_type(rust_socketio::TransportType::Polling)
            .opening_header("Cookie", cookie)
            .on("operation", make_callback_v4(Arc::clone(&tx), "operation"))
            .on("doc", make_callback_v4(Arc::clone(&tx), "doc"))
            .on(
                "cursor activity",
                make_callback_v4(Arc::clone(&tx), "cursor activity"),
            )
            .on("selection", make_callback_v4(Arc::clone(&tx), "selection"))
            .on("ack", make_callback_v4(Arc::clone(&tx), "ack"))
            .connect()
            .await
            .expect("Connection failed"),
        )
    } else {
        Box::new(
            socketio2::asynchronous::ClientBuilder::new(format!(
                "{server}/socket.io/?noteId={note}"
            ))
            .transport_type(rust_socketio_v2::TransportType::Polling)
            .opening_header("Cookie", cookie)
            .on("operation", make_callback_v2(Arc::clone(&tx), "operation"))
            .on("doc", make_callback_v2(Arc::clone(&tx), "doc"))
            .on(
                "cursor activity",
                make_callback_v2(Arc::clone(&tx), "cursor activity"),
            )
            .on("selection", make_callback_v2(Arc::clone(&tx), "selection"))
            .on("ack", make_callback_v2(Arc::clone(&tx), "ack"))
            .connect()
            .await
            .expect("Connection failed"),
        )
    };

    (socket, rx)
}

struct HedgedocEnd {
    socket: Box<dyn Socket>,
    rx: mpsc::Receiver<(String, Payload)>,
    pipe: Box<
        dyn Pipe<
                EditorProtocolMessageFromEditor,
                (String, Payload),
                (String, Payload),
                EditorProtocolMessageToEditor,
            >,
    >,
}

impl HedgedocEnd {
    async fn new(url: String) -> Self {
        let (socket, rx) = create_socket(&url).await;

        let truth = Truth::default();
        let ot = OneSidedOT::default();
        let hedgedoc = HedgedocBinding::default();

        let pipe = glue![ot, truth, Flip::new(hedgedoc)];

        Self {
            socket,
            rx,
            pipe: Box::new(pipe),
        }
    }
}

#[tokio::main]
async fn main() {
    let mut editor_protocol = glue![
        ContentLengthCodec::default(),
        AutoAcceptingJsonRpc::default(),
    ];

    let mut buf = vec![0; 1024];
    let mut stdin = tokio::io::stdin();

    let mut ends: HashMap<String, HedgedocEnd> = HashMap::default();

    // Then, start the full pipeline.
    let mut running = true;
    'outer: while running {
        if let Some(message) = editor_protocol.poll_transmit_from_io() {
            match message {
                EditorProtocolMessageFromEditor::Open { uri, content } => {
                    if !ends.contains_key(&uri) {
                        let mut end = HedgedocEnd::new(uri.clone()).await;

                        // Process first message from Hedgedoc direction, so that it determines the content.
                        let socket_message = end.rx.recv().await.unwrap();
                        end.pipe.handle_input_to_io(socket_message);

                        ends.insert(uri.clone(), end);
                    };

                    let end = ends.get_mut(&uri).unwrap();

                    // Then put "open" message in the pipe.
                    end.pipe
                        .handle_input_from_io(EditorProtocolMessageFromEditor::Open {
                            uri: uri.clone(),
                            content,
                        });
                }
                EditorProtocolMessageFromEditor::Edit {
                    uri,
                    revision,
                    delta,
                } => {
                    let end = ends.get_mut(&uri).unwrap();
                    end.pipe
                        .handle_input_from_io(EditorProtocolMessageFromEditor::Edit {
                            uri,
                            revision,
                            delta,
                        })
                }
                EditorProtocolMessageFromEditor::Cursor { uri, ranges } => {
                    let end = ends.get_mut(&uri).unwrap();
                    end.pipe
                        .handle_input_from_io(EditorProtocolMessageFromEditor::Cursor {
                            uri,
                            ranges,
                        })
                }
                _ => {}
            }
            continue;
        }

        if let Some(message) = editor_protocol.poll_transmit_to_io() {
            print!("{message}");
            std::io::stdout().flush().unwrap();
            continue;
        }

        for end in ends.values_mut() {
            if let Some(message) = end.pipe.poll_transmit_to_io() {
                editor_protocol.handle_input_to_io(message);
                continue 'outer;
            }
            if let Some((event, data)) = end.pipe.poll_transmit_from_io() {
                end.socket.emit(&event, data).await.unwrap();
                continue 'outer;
            }
        }

        let mut futures: FuturesUnordered<_> = Default::default();
        for end in ends.values_mut() {
            futures.push(Box::pin(end.rx.recv()));
        }

        tokio::select! {
            msg = futures.next(), if !futures.is_empty() => {
                // Explicitly drop, to be able to access ends.
                drop(futures);

                if let Some(Some(msg)) = msg {
                    // TODO: Don't assume there's only one end.
                    let end = ends.values_mut().next().unwrap();
                    end.pipe.handle_input_to_io(msg);
                }
            }
            result = stdin.read(&mut buf) => {
                match result {
                    Ok(0) => {
                        // eof
                        running = false;
                    }
                    Ok(n) => {
                        editor_protocol.handle_input_from_io(String::from_utf8(buf[..n].to_vec()).unwrap());
                    }
                    Err(e) => {
                        eprintln!("Error reading from stdin: {e}");
                        running = false;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truth() {
        let mut truth = Truth::default();
        truth.handle_input_from_io(ComponentMessage::Open {
            file_path: RelativePath::new("file"),
            content: "foo".to_string(),
        });
        assert_eq!(truth.content, Some("foo".to_string()));
        truth.handle_input_to_io(ComponentMessage::Open {
            file_path: RelativePath::new("file"),
            content: "oo".to_string(),
        });
        assert_eq!(truth.content, Some("foo".to_string()));
        let _from_io = truth.poll_transmit_from_io().unwrap();
    }
}
