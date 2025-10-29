-- Inputs: ARGV[1]=token, ARGV[2]=project_id, ARGV[3]=timestamp
local token   = ARGV[1]
local project = ARGV[2]
local ts      = ARGV[3]

local token_key = "token:" .. token
local token_data = redis.call("HGETALL", token_key)
if not token_data or #token_data == 0 then
  return {err="INVALID_TOKEN"}
end

local team_id = nil
local used = nil
for i = 1, #token_data, 2 do
  if token_data[i] == "team_id" then
    team_id = token_data[i+1]
  elseif token_data[i] == "used" then
    used = token_data[i+1]
  end
end

if used == "1" then
  return {err="USED_TOKEN"}
end
if not team_id then
  return {err="NO_TEAM"}
end

local picked_key = "team:" .. team_id .. ":picked"
local already = redis.call("GET", picked_key)
if already and already ~= "NONE" then
  return {err="ALREADY_PICKED"}
end

local slot_key = "project:" .. project .. ":slots"
local slots = tonumber(redis.call("GET", slot_key) or "0")
if slots <= 0 then
  return {err="SOLD_OUT"}
end

redis.call("DECR", slot_key)
redis.call("SET", picked_key, project)
redis.call("HSET", token_key, "used", "1")
redis.call("RPUSH", "picks:list", team_id .. "|" .. project .. "|" .. ts)

return {ok=tostring(slots - 1)}
