import assert from 'node:assert/strict';
import test from 'node:test';
import {timeline} from './operations.js';

test('timeline sorts events, preserves the input, and escapes late evidence',()=>{
  const source=[{createdAt:130,eventType:'LATE_RESULT',detail:'<x>'},{createdAt:40,eventType:'SUBMITTED'}];
  const result=timeline(source,100,x=>String(x??'').replaceAll('<','&lt;'),String,{});
  assert.ok(result.indexOf('已提交')<result.indexOf('收到迟到结果'));
  assert.match(result,/提前 60 ms/);
  assert.match(result,/计划后 30 ms/);
  assert.doesNotMatch(result,/<x>/);
  assert.equal(source[0].createdAt,130);
});
