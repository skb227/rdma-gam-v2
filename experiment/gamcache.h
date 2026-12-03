#pragma once

#include <unordered_map>
#include <mutex>
#include <shared_mutex>
#include <unistd.h>
#include <random> 
// #include <vector>

#include <remus/remus.h>
#include "components.h"

using CT = std::shared_ptr<remus::SimpleAsyncComputeThread>; 

class GAMcache {

    // ptr to the directory on MN0
    remus::rdma_ptr<DirEntry> dirptr; 

    // this node 
    uint64_t thisID; 

    // local cache
    std::vector<Bucket> cache{CACHE_SIZE};

    // invalidation table  -- for now, a vector where index matches key 
    remus::rdma_ptr<InvTable> invtab; 
    std::unordered_map<uint64_t, remus::rdma_ptr<InvTable>> invmap;

    // to localize invbit access
    uint64_t read_invbit(remus::rdma_ptr<uint64_t> p, CT &ct) {
        if (thisID == p.id()) {
            return __atomic_load_n(reinterpret_cast<uint64_t*>(p.address()), __ATOMIC_ACQUIRE); 
        }
        return ct->Read(p); 
    }
    void clear_invbit(remus::rdma_ptr<uint64_t> p, CT &ct) {
        if (thisID == p.id()) {
            __atomic_store_n(reinterpret_cast<uint64_t*>(p.address()), (uint64_t)0, __ATOMIC_RELEASE); 
        } else {
            ct->Write(p, (uint64_t)0); 
        }
    }
    
    // backoff for acquire 
    static inline void pause_ns(uint64_t ns) {
        auto end = std::chrono::steady_clock::now() + std::chrono::nanoseconds(ns);
        while (std::chrono::steady_clock::now() < end) {
            __builtin_ia32_pause(); 
        }
    }

    // acquire lock on data entry 
    remus::rdma_ptr<uint64_t> acquire(remus::rdma_ptr<DataEntry> dataentry, CT &ct) {      //, std::atomic<uint64_t> &cas_fails) {
        // build lock ptr 
        remus::rdma_ptr<uint64_t> lockptr(dataentry.raw() + offsetof(DataEntry, lock)); 

        // for backoff 
        thread_local std::mt19937_64 rng{std::random_device{}()};
        uint64_t delay = BACKOFF_MIN_NS; 

        while (true) {  // loop to keep trying (spin lock) 
            //if (lockptr.compare_exchange_weak(0, 1, ct)) {        // ~ equivalent to tas
            
            if (ct->CompareAndSwap(lockptr, (uint64_t)0, (uint64_t)1)) { 
                break;
            }

            pause_ns(delay + rng() % delay); 
            delay = std::min<uint64_t>(delay * 2, BACKOFF_MAX_NS);

            // to always make cas true: 
            // break;
            // to use write instead of cas: 
            // ct->Write(lockptr, (uint64_t)0); 
            // break;
            // std::this_thread::yield(); 
        } 
        return lockptr; 
    }

    // release lock on data entry 
    void release(remus::rdma_ptr<uint64_t> lockptr, CT &ct) {
        ct->Write(lockptr, (uint64_t)0); 
    }

    Bucket& getbucket(uint64_t key) {
        return cache[key % CACHE_SIZE];
    }

public: 

    GAMcache(uint64_t nodeID, remus::rdma_ptr<DirEntry> dir, remus::rdma_ptr<InvTable> invtable, std::unordered_map<uint64_t, remus::rdma_ptr<InvTable>> invmap) 
        : dirptr(dir), thisID(nodeID), invtab(invtable), invmap(invmap) {}

    // uint64_t read(uint64_t key, CT &ct, Metrics &m) {
    uint64_t read(uint64_t key, CT &ct) { 
        // to shut compiler up about thisid 
        // if (thisID == 1000000) { return 0; }

        // get cache bucket
        Bucket &buc = getbucket(key);

        // get the ptr to entries[key] DirEntry
        remus::rdma_ptr<DirEntry> direntryptr = dirptr + key;

        // first check if key is cached 

        // get shared lock on bucket 
        std::shared_lock<std::shared_mutex> slock(buc.weakl);

        // invtable pointer 
        remus::rdma_ptr<uint64_t> invbitptr (invtab.raw() + offsetof(InvTable, invbits) + key*sizeof(uint64_t));

        // check if entry exists in bucket
        auto itr = buc.entries.find(key); 
        if (itr != buc.entries.end() && itr->second.flag != INVALID && read_invbit(invbitptr, ct) == 0) {
            uint64_t v = itr->second.data[0]; 
            return v; 
        }

        /*
        auto itr = buc.entries.find(key);
        if (itr != buc.entries.end()) {
            if (itr->second.flag != INVALID) {
                uint64_t invbit; 
                // try to locally read (invbit table should be on this node, but check to be safe)
                if (thisID == invbitptr.id()) {
                    auto *localptr = reinterpret_cast<uint64_t*>(invbitptr.address()); 
                    invbit = *localptr; 
                } else {
                    // atomic read 
                    invbit = ct->Read(invbitptr);
                    // uint64_t invbit = ct->CompareAndSwap(invbitptr, (uint64_t)1, (uint64_t)0);
                }
                // if invbit is valid, return data 
                if (invbit == 0) {
                    uint64_t v = itr->second.data[0]; 
                    return v; 
                }
            }
        }
        */

        // otherwise, not cached or invalid:

        // unlock cache bucket
        slock.unlock(); 

        // get single mutex 
        std::unique_lock<std::mutex> sl(buc.strongl);  

        // get xlock on bucket to add new entry 
        // std::unique_lock<std::shared_mutex> xlock(buc.mtxlock);

        // check if cached but invalid -- take the data entry addr 
        remus::rdma_ptr<DataEntry> dataptr; 

        // new iterator for new 
        auto itr2 = buc.entries.find(key); 
        bool cached = (itr2 != buc.entries.end()); 

        // check if another thread refilled 

        /*
        uint64_t invbit; 
        if (thisID == invbitptr.id()) {
            auto *localptr = reinterpret_cast<uint64_t*>(invbitptr.address()); 
            invbit = *localptr; 
        } else {
            // atomic read 
            invbit = ct->Read(invbitptr);
            // uint64_t invbit = ct->CompareAndSwap(invbitptr, (uint64_t)1, (uint64_t)0);
        }
        if (cached && itr2->second.flag != INVALID && invbit == 0) {
            return itr2->second.data[0]; 
        }
        */

        if (cached && itr2->second.flag != INVALID && read_invbit(invbitptr, ct) == 0) {
            uint64_t v = itr2->second.data[0]; 
            return v; 
        }

        // if cached -- use cached data ptr (never modified) 
        if (cached) {
            dataptr = itr2->second.ptr; 
            // re check here? 
        } else {
        // no cached -- rdma read to DirEntry 
            DirEntry entry = ct->Read(direntryptr); 
            dataptr = entry.ptr; 
        }

        // lock the DataEntry
        auto lockptr = acquire(dataptr, ct); 

        // read the new data entry 
        DataEntry data = ct->Read(dataptr); 

        // check if this node is already registered in slist 
        bool found = false; 
        for (uint64_t i = 0; i < data.slist_cnt; i++) {
            if (data.slist[i] == thisID) {
                found = true; 
                break;
            }
        }

        // need to update slist of DirEntry (if was invalidated or never cached before)
        if (found == false) {
            // update the slist_cnt and slist, then write it to dataptr at once 
            if (data.slist_cnt < NUM_NODES) {
                data.slist[data.slist_cnt] = thisID; 
                data.slist_cnt = data.slist_cnt + 1; 
                ct->Write(dataptr, data);
            }
        } 

        // update invbit table 
        // if (thisID == invbitptr.id()) {
        //     auto *localptr = reinterpret_cast<uint64_t*>(invbitptr.address()); 
        //     *localptr = 0;  
        // } else {
        //     // atomic read 
        //     invbit = ct->CompareAndSwap(invbitptr, (uint64_t)1, (uint64_t)0);
        //     // uint64_t invbit = ct->CompareAndSwap(invbitptr, (uint64_t)1, (uint64_t)0);
        // }
        // ct->CompareAndSwap(invbitptr, (uint64_t)1, (uint64_t)0);

        // cache the entry 
        CacheLine cline{}; 
        cline.flag = SHARED; 
        cline.data[0] = data.value; 
        // cline.ptr = entry.ptr; 
        cline.ptr = dataptr; 

        // xlock cache
        {
            std::unique_lock<std::shared_mutex> xlock(buc.weakl);
            buc.entries[key] = cline; 
        }

        // clear invibt 
        if (cached) {
            clear_invbit(invbitptr, ct); 
            /*
            // ct->Write(invbitptr, (uint64_t)0); 
            if (thisID == invbitptr.id()) {
                auto *localptr = reinterpret_cast<uint64_t*>(invbitptr.address()); 
                *localptr = 0;  
            } else {
                // atomic read 
                ct->Write(invbitptr, (uint64_t)0);
                // uint64_t invbit = ct->CompareAndSwap(invbitptr, (uint64_t)1, (uint64_t)0);
            }
            */
        }

        release(lockptr, ct); 

        // return the data
        return data.value; 
    }



// void write(uint64_t key, uint64_t val, CT &ct, Metrics &m) {
void write(uint64_t key, uint64_t val, CT &ct) {
    // get cache bucket 
    Bucket &buc = getbucket(key);

    // acquire strong lock 
    std::unique_lock<std::mutex> sl(buc.strongl); 

    // holder for DataEntry ptr 
    remus::rdma_ptr<DataEntry> dataptr;
    
    bool cached = false; 
    
    // get xlock on cache
    {
        std::unique_lock<std::shared_mutex> xlock(buc.weakl);

        // check if key is in cache
        auto itr = buc.entries.find(key);
        if (itr != buc.entries.end()) {
            // if cached, invalidate        -- IOW
            itr->second.flag = INVALID; 
            dataptr = itr->second.ptr; 
            cached = true; 

            // if cached, update cache      -- UOW
            // itr->second.data[0] = val;
        }
    }

    // get the ptr to entries[key] DirEntry
    remus::rdma_ptr<DirEntry> direntryptr = dirptr + key;

    // if cached -- use cached data ptr (never modified) 
    
    if (!cached) {
    // not cached -- rdma read to DirEntry 
        DirEntry entry = ct->Read(direntryptr); 
        dataptr = entry.ptr; 
    }

    // lock DataE 
    auto lockptr = acquire(dataptr, ct); 

    // release lock on cache
    // xlock.unlock(); 

    // read DataE for slist 
    DataEntry data = ct->Read(dataptr); 
    uint64_t cnt = data.slist_cnt; 

    // invalidate each sharing node's inval bit for this key 
    for (uint64_t i = 0; i < cnt; i++) {
        uint64_t s_node = data.slist[i]; 
        if (s_node == thisID) continue;

        auto itr = invmap.find(s_node); 
        if (itr == invmap.end()) continue; 

        // else write inv bit to 1 
        remus::rdma_ptr<uint64_t> remote_bitptr (itr->second.raw() + offsetof(InvTable, invbits) + key * sizeof(uint64_t)); 
        ct->Write(remote_bitptr, (uint64_t)1); 
    }

    // update slist_cnt and value of DataE, write it back at once 
    data.slist_cnt = 0; 
    data.value = val; 
    ct->Write(dataptr, data);

    // and then clear the slist cnt
    // ct->Write(cntptr, (uint64_t)0); 

    // rdma addr for value 
    // remus::rdma_ptr<uint64_t> valptr(dataptr.raw() + offsetof(DataEntry, value)); 

    // write new value
    // ct->Write(valptr, val); 

    // invalidate caches on nodes that have previously read (cached) the key 

    // release lock 
    release(lockptr, ct);  
    
    // release strong lock 
    // sl.unlock(); 
    
}


// helper for remote microbenchmark to invalidate on a one node, one thread configuration 
void invalidate(uint64_t key, CT &ct) {
    // get cache bucket 
    Bucket &buc = getbucket(key);

    // check if key is in cache
    auto itr = buc.entries.find(key);
    if (itr != buc.entries.end()) {
        itr->second.flag = INVALID; 
    }

    // get the ptr to entries[key] DirEntry
    remus::rdma_ptr<DirEntry> direntryptr = dirptr + key;

    // holder for DataEntry ptr 
    remus::rdma_ptr<DataEntry> dataptr; 

    // if cached -- use cached data ptr (never modified) 
    if (itr != buc.entries.end()) {
        dataptr = itr->second.ptr; 
    } else {
    // not cached -- rdma read to DirEntry 
        DirEntry entry = ct->Read(direntryptr); 
        dataptr = entry.ptr; 
    }

    // read DataE for slist 
    DataEntry data = ct->Read(dataptr); 
    uint64_t cnt = data.slist_cnt; 

    // invalidate each sharing node's inval bit for this key 
    for (uint64_t i = 0; i < cnt; i++) {
        uint64_t s_node = data.slist[i]; 
        // if (s_node == thisID) continue;                              // uncomment for update on write !! 

        auto itr = invmap.find(s_node); 
        if (itr == invmap.end()) continue; 

        // else write inv bit to 1 
        remus::rdma_ptr<uint64_t> remote_bitptr (itr->second.raw() + offsetof(InvTable, invbits) + key * sizeof(uint64_t)); 
        ct->Write(remote_bitptr, (uint64_t)1); 
    }

    // update slist_cnt and value of DataE, write it back at once 
    data.slist_cnt = 0; 
    ct->Write(dataptr, data);
}

};