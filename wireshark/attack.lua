--[[
attack.lua - Wireshark dissector for the attACK quiz protocol (optional helper).

What it does
  * TCP port 5000: reassembles the byte stream into attACK frames using the
    4-byte big-endian length prefix (report Section 2.2), even when one frame is
    split over several TCP segments or one segment carries several frames.
    Each frame is shown with its length, its message type and its JSON body
    (decoded by Wireshark's built-in JSON dissector).
  * UDP port 5001: each datagram is one JSON message (HEARTBEAT / TIMER_TICK).
  * The Info column shows the message types, e.g. "JOIN_ROOM, LEAVE".

Install
  Wireshark > Help > About Wireshark > Folders > "Personal Lua Plugins":
  copy this file there and restart Wireshark (or press Ctrl+Shift+L).
  Or for one run:   wireshark -X lua_script:attack.lua
                    tshark    -X lua_script:attack.lua -r capture.pcapng

Display filters it adds
  attack                         all attACK TCP frames
  attack.type == "SUBMIT_ANSWER" one message type
  attack_udp.type == "TIMER_TICK" && attack_udp.seq > 10
]]

local p_tcp = Proto("attack", "attACK Quiz Protocol (TCP)")
local p_udp = Proto("attack_udp", "attACK Quiz Protocol (UDP)")

local f_len  = ProtoField.uint32("attack.length", "Body length (bytes)", base.DEC)
local f_type = ProtoField.string("attack.type", "Message type")
local f_body = ProtoField.string("attack.body", "JSON body")
p_tcp.fields = { f_len, f_type, f_body }

local u_type = ProtoField.string("attack_udp.type", "Message type")
local u_seq  = ProtoField.uint32("attack_udp.seq", "Sequence number", base.DEC)
local u_body = ProtoField.string("attack_udp.body", "JSON body")
p_udp.fields = { u_type, u_seq, u_body }

local json = Dissector.get("json")
local seen = {}

local function msg_type(s)
    return s:match('"type"%s*:%s*"([%w_]+)"') or "MALFORMED"
end

local function set_info(pinfo, text)
    local n = pinfo.number
    if seen[n] == nil then
        seen[n] = {}
    end
    table.insert(seen[n], text)
    pinfo.cols.protocol = "attACK"
    pinfo.cols.info = table.concat(seen[n], ", ")
end

local function dissect_frame(tvb, pinfo, tree)
    local len = tvb(0, 4):uint()
    local t = tree:add(p_tcp, tvb(0, len + 4))
    t:add(f_len, tvb(0, 4))
    if len == 0 then
        t:add(f_type, "(empty frame)")
        set_info(pinfo, "EMPTY_FRAME")
        return 4
    end
    local body = tvb(4, len)
    local s = body:string(base.UNICODE)
    local mt = msg_type(s)
    t:add(f_type, body, mt)
    t:add(f_body, body, s)
    t:append_text(": " .. mt)
    if json ~= nil then
        pcall(function() json:call(body:tvb(), pinfo, t) end)
    end
    set_info(pinfo, mt)
    return len + 4
end

local function frame_len(tvb, pinfo, offset)
    return tvb(offset, 4):uint() + 4
end

function p_tcp.dissector(tvb, pinfo, tree)
    seen[pinfo.number] = nil
    dissect_tcp_pdus(tvb, tree, 4, frame_len, dissect_frame, true)
    return tvb:len()
end

function p_udp.dissector(tvb, pinfo, tree)
    local s = tvb():string(base.UNICODE)
    local t = tree:add(p_udp, tvb())
    local mt = msg_type(s)
    t:add(u_type, tvb(), mt)
    local seq = tonumber(s:match('"seq"%s*:%s*(%d+)'))
    if seq ~= nil then
        t:add(u_seq, tvb(), seq)
    end
    t:add(u_body, tvb(), s)
    t:append_text(": " .. mt)
    if json ~= nil then
        pcall(function() json:call(tvb, pinfo, t) end)
    end
    local extra = ""
    local rem = s:match('"remaining"%s*:%s*(%d+)')
    if seq ~= nil then extra = " seq=" .. seq end
    if rem ~= nil then extra = extra .. " remaining=" .. rem end
    pinfo.cols.protocol = "attACK/UDP"
    pinfo.cols.info = mt .. extra
    return tvb:len()
end

DissectorTable.get("tcp.port"):add(5000, p_tcp)
DissectorTable.get("udp.port"):add(5001, p_udp)
