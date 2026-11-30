/************************************************************************
 * EOS - the CERN Disk Storage System                                   *
 * Copyright (C) 2015 CERN/Switzerland                                  *
 *                                                                      *
 * This program is free software: you can redistribute it and/or modify *
 * it under the terms of the GNU General Public License as published by *
 * the Free Software Foundation, either version 3 of the License, or    *
 * (at your option) any later version.                                  *
 *                                                                      *
 * This program is distributed in the hope that it will be useful,      *
 * but WITHOUT ANY WARRANTY; without even the implied warranty of       *
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the        *
 * GNU General Public License for more details.                         *
 *                                                                      *
 * You should have received a copy of the GNU General Public License    *
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.*
 ************************************************************************/

//------------------------------------------------------------------------------
//! @author Elvin Sindrilaru <esindril@cern.ch>
//! @brief Class representing the file metadata interface
//------------------------------------------------------------------------------

#ifndef EOS_NS_IFILE_MD_HH
#define EOS_NS_IFILE_MD_HH

#include "namespace/Namespace.hh"
#include "namespace/interface/IContainerMD.hh"
#include "namespace/interface/Identifiers.hh"
#include "namespace/locking/NSObjectLocker.hh"
#include "namespace/utils/Buffer.hh"
#include "namespace/utils/LocalityHint.hh"
#include <memory>
#include <stdint.h>
#include <string>
#include <sys/time.h>
#include "namespace/MDLocking.hh"
#include "common/LayoutId.hh"

EOSNSNAMESPACE_BEGIN

//----------------------------------------------------------------------------
//! Stored compression potential. Zero means the scanner has not reported one.
//! A report is stored as kCPotentialMeasured + percent, so a measured 0% is
//! not the same value as a file that has not been scanned.
//----------------------------------------------------------------------------
constexpr uint32_t kCPotentialMeasured = 256;

inline bool
CPotentialIsMeasured(uint32_t stored)
{
  return (stored >= kCPotentialMeasured) &&
         (stored <= (kCPotentialMeasured + 100));
}

inline uint32_t
EncodeCPotential(uint32_t percent)
{
  return percent > 100 ? 0 : kCPotentialMeasured + percent;
}

inline uint32_t
DecodeCPotential(uint32_t stored)
{
  return CPotentialIsMeasured(stored) ? stored - kCPotentialMeasured : 0;
}

//----------------------------------------------------------------------------
//! Text for file info. An already compressed file that has not been measured
//! is shown as 0: its stored bytes are the compressed image.
//----------------------------------------------------------------------------
inline std::string
FormatCPotential(bool measured, uint32_t percent, bool compressed,
                 bool with_percent)
{
  if (!measured && !compressed) {
    return "-";
  }

  std::string text = std::to_string(measured ? percent : 0);

  if (with_percent) {
    text += '%';
  }

  return text;
}

class IFileMDSvc;

//------------------------------------------------------------------------------
//! Interface to file metadata
//------------------------------------------------------------------------------
class IFileMD : public LockableNSObjMD
{
public:
  //----------------------------------------------------------------------------
  //! Type definitions
  //----------------------------------------------------------------------------
  typedef uint64_t id_t;
  typedef uint32_t location_t;
  typedef uint32_t layoutId_t;
  typedef struct timespec ctime_t;
  typedef std::vector<location_t> LocationVector;
  typedef std::map<std::string, std::string> XAttrMap;
  typedef std::map<std::string, std::string> QoSAttrMap;
  using identifier_t = FileIdentifier;

  //----------------------------------------------------------------------------
  //! Constructor
  //----------------------------------------------------------------------------
  IFileMD(): LockableNSObjMD(), mIsDeleted(false) {};

  //----------------------------------------------------------------------------
  //! Destructor
  //----------------------------------------------------------------------------
  virtual ~IFileMD() {};

  //----------------------------------------------------------------------------
  //! Virtual copy constructor
  //----------------------------------------------------------------------------
  virtual IFileMD* clone() const = 0;

  //----------------------------------------------------------------------------
  //! Get file id
  //----------------------------------------------------------------------------
  virtual IFileMD::id_t getId() const = 0;

  //----------------------------------------------------------------------------
  //! Get file identifier
  //----------------------------------------------------------------------------
  virtual identifier_t getIdentifier() const = 0;

  //----------------------------------------------------------------------------
  //! Get creation time
  //----------------------------------------------------------------------------
  virtual void getCTime(ctime_t& ctime) const = 0;

  //----------------------------------------------------------------------------
  //! Set creation time
  //----------------------------------------------------------------------------
  virtual void setCTime(ctime_t ctime) = 0;

  //----------------------------------------------------------------------------
  //! Set creation time to now
  //----------------------------------------------------------------------------
  virtual void setCTimeNow() = 0;

  //----------------------------------------------------------------------------
  //! Get modification time
  //----------------------------------------------------------------------------
  virtual void getMTime(ctime_t& mtime) const = 0;

  //----------------------------------------------------------------------------
  //! Set modification time
  //----------------------------------------------------------------------------
  virtual void setMTime(ctime_t mtime) = 0;

  //----------------------------------------------------------------------------
  //! Set modification time to now
  //----------------------------------------------------------------------------
  virtual void setMTimeNow() = 0;

  //----------------------------------------------------------------------------
  //! Get access time
  //----------------------------------------------------------------------------
  virtual void getATime(ctime_t& ctime) const = 0;

  //----------------------------------------------------------------------------
  //! Set access time
  //----------------------------------------------------------------------------
  virtual void setATime(ctime_t atime) = 0;

  //----------------------------------------------------------------------------
  //! Set access time to now
  //----------------------------------------------------------------------------
  virtual bool setATimeNow(uint64_t olderthan) = 0;

  //----------------------------------------------------------------------------
  //! get sync time
  //----------------------------------------------------------------------------
  virtual void getSyncTime(ctime_t& stime) const = 0;

  //----------------------------------------------------------------------------
  //! Set sync time
  //----------------------------------------------------------------------------
  virtual void setSyncTime(ctime_t stime) = 0;

  //----------------------------------------------------------------------------
  //! Set sync time
  //----------------------------------------------------------------------------
  virtual void setSyncTimeNow() = 0;

  //----------------------------------------------------------------------------
  //! Get clone id
  //----------------------------------------------------------------------------
  virtual uint64_t getCloneId() const = 0;

  //----------------------------------------------------------------------------
  //! Set clone id
  //----------------------------------------------------------------------------
  virtual void setCloneId(uint64_t id) = 0;

  //----------------------------------------------------------------------------
  //! Get cloneFST
  //----------------------------------------------------------------------------
  virtual const std::string getCloneFST() const = 0;

  //----------------------------------------------------------------------------
  //! Set cloneFST
  //----------------------------------------------------------------------------
  virtual void setCloneFST(const std::string& data) = 0;

  //----------------------------------------------------------------------------
  //! Get read-through cache location filesystem id (0 = none)
  //----------------------------------------------------------------------------
  virtual location_t getCacheLocation() const = 0;

  //----------------------------------------------------------------------------
  //! Set read-through cache location filesystem id (0 = none)
  //----------------------------------------------------------------------------
  virtual void setCacheLocation(location_t location) = 0;

  //----------------------------------------------------------------------------
  //! Get size
  //----------------------------------------------------------------------------
  virtual uint64_t getSize() const = 0;

  //----------------------------------------------------------------------------
  //! Set size - 48 bytes will be used
  //----------------------------------------------------------------------------
  virtual void setSize(uint64_t size) = 0;

  //----------------------------------------------------------------------------
  //! Compressed size in bytes. Zero until the FST conversion records it.
  //----------------------------------------------------------------------------
  virtual uint64_t getCSize() const = 0;

  //----------------------------------------------------------------------------
  //! Record the compressed size measured by conversion.
  //----------------------------------------------------------------------------
  virtual void setCSize(uint64_t size) = 0;

  //----------------------------------------------------------------------------
  //! True once the scanner has stored a compression potential.
  //----------------------------------------------------------------------------
  virtual bool hasCPotential() const = 0;

  //----------------------------------------------------------------------------
  //! Compression potential in percent, 0-100. Zero when it has not been
  //! measured; use hasCPotential() to tell that apart from a measured 0%.
  //----------------------------------------------------------------------------
  virtual uint32_t getCPotential() const = 0;

  //----------------------------------------------------------------------------
  //! Record the compression potential measured from the file's byte entropy.
  //! @param potential percent, 0-100
  //----------------------------------------------------------------------------
  virtual void setCPotential(uint32_t potential) = 0;

  //----------------------------------------------------------------------------
  //! Protobuf base of bytes read. Live traffic is stored beside the file
  //! record and added to this value when the counters are shown.
  //----------------------------------------------------------------------------
  virtual uint64_t getTotalRBytes() const = 0;

  //----------------------------------------------------------------------------
  //! Add bytes read onto the protobuf base. The sum saturates. A non-zero add
  //! also counts one read-byte commit. Live close reports do not call this.
  //----------------------------------------------------------------------------
  virtual void addTotalRBytes(uint64_t bytes) = 0;

  //----------------------------------------------------------------------------
  //! Protobuf base of read-byte commits.
  //----------------------------------------------------------------------------
  virtual uint64_t getTotalRbc() const = 0;

  //----------------------------------------------------------------------------
  //! Protobuf base of bytes written.
  //----------------------------------------------------------------------------
  virtual uint64_t getTotalUBytes() const = 0;

  //----------------------------------------------------------------------------
  //! Add bytes written onto the protobuf base. The sum saturates. A non-zero
  //! add also counts one update-byte commit. Live close reports do not call this.
  //----------------------------------------------------------------------------
  virtual void addTotalUBytes(uint64_t bytes) = 0;

  //----------------------------------------------------------------------------
  //! Protobuf base of update-byte commits.
  //----------------------------------------------------------------------------
  virtual uint64_t getTotalUbc() const = 0;

  //----------------------------------------------------------------------------
  //! Get tag
  //----------------------------------------------------------------------------
  virtual IContainerMD::id_t getContainerId() const = 0;

  //----------------------------------------------------------------------------
  //! Set tag
  //----------------------------------------------------------------------------
  virtual void setContainerId(IContainerMD::id_t containerId) = 0;

  //----------------------------------------------------------------------------
  //! Get checksum
  //----------------------------------------------------------------------------
  virtual const Buffer getChecksum() const = 0;

  //----------------------------------------------------------------------------
  //! Set checksum
  //----------------------------------------------------------------------------
  virtual void setChecksum(const Buffer& checksum) = 0;

  //----------------------------------------------------------------------------
  //! Clear checksum
  //----------------------------------------------------------------------------
  virtual void clearChecksum(uint8_t size = 20) = 0;

  //----------------------------------------------------------------------------
  //! Set checksum
  //!
  //! @param checksum address of a memory location string the checksum
  //! @param size     size of the checksum in bytes
  //----------------------------------------------------------------------------
  virtual void setChecksum(const void* checksum, uint8_t size) = 0;

  //----------------------------------------------------------------------------
  //! Add alternative checksum
  //!
  //! @param checksumType type of the checksum to store
  //! @param checksum address of a memory location string the checksum
  //! @param size     size of the checksum in bytes
  //----------------------------------------------------------------------------
  virtual void addAltXs(eos::common::LayoutId::eChecksum
                        checksumType, const char* checksum, size_t size) = 0;

  //----------------------------------------------------------------------------
  //! Get all the alternative checksums stored for the file
  //----------------------------------------------------------------------------
  virtual std::map<eos::common::LayoutId::eChecksum, std::string>
  getAltXs() const = 0;

  //----------------------------------------------------------------------------
  //! Clear the alternative checksums
  //----------------------------------------------------------------------------
  virtual void clearAltXs() = 0;

  //----------------------------------------------------------------------------
  //! Remove the alternative checksum
  //!
  //! @param checksumType type of the checksum
  //----------------------------------------------------------------------------
  virtual void removeAltXs(eos::common::LayoutId::eChecksum type) = 0;

  //----------------------------------------------------------------------------
  //! Get name
  //----------------------------------------------------------------------------
  virtual const std::string getName() const = 0;

  //----------------------------------------------------------------------------
  //! Set name
  //----------------------------------------------------------------------------
  virtual void setName(const std::string& name) = 0;

  //----------------------------------------------------------------------------
  //! Add location
  //----------------------------------------------------------------------------
  virtual void addLocation(location_t location) = 0;

  //----------------------------------------------------------------------------
  //! Get vector with all the locations
  //----------------------------------------------------------------------------
  virtual LocationVector getLocations() const = 0;

  //----------------------------------------------------------------------------
  //! Get location
  //----------------------------------------------------------------------------
  virtual location_t getLocation(unsigned int index) = 0;

  //----------------------------------------------------------------------------
  //! Remove location that was previously unlinked
  //----------------------------------------------------------------------------
  virtual void removeLocation(location_t location) = 0;

  //----------------------------------------------------------------------------
  //! Remove all locations that were previously unlinked
  //----------------------------------------------------------------------------
  virtual void removeAllLocations() = 0;

  //----------------------------------------------------------------------------
  //! Get vector with all unlinked locations
  //----------------------------------------------------------------------------
  virtual LocationVector getUnlinkedLocations() const = 0;

  //----------------------------------------------------------------------------
  //! Unlink location
  //----------------------------------------------------------------------------
  virtual void unlinkLocation(location_t location) = 0;

  //----------------------------------------------------------------------------
  //! Unlink all locations
  //----------------------------------------------------------------------------
  virtual void unlinkAllLocations() = 0;

  //----------------------------------------------------------------------------
  //! Clear unlinked locations without notifying the listeners
  //----------------------------------------------------------------------------
  virtual void clearUnlinkedLocations() = 0;

  //----------------------------------------------------------------------------
  //! Test the unlinked location
  //----------------------------------------------------------------------------
  virtual bool hasUnlinkedLocation(location_t location) = 0;

  //----------------------------------------------------------------------------
  //! Get number of unlinked locations
  //----------------------------------------------------------------------------
  virtual size_t getNumUnlinkedLocation() const = 0;

  //----------------------------------------------------------------------------
  //! Clear locations without notifying the listeners
  //----------------------------------------------------------------------------
  virtual void clearLocations() = 0;

  //----------------------------------------------------------------------------
  //! Test the location
  //----------------------------------------------------------------------------
  virtual bool hasLocation(location_t location) = 0;

  //----------------------------------------------------------------------------
  //! Get number of location
  //----------------------------------------------------------------------------
  virtual size_t getNumLocation() const = 0;

  //----------------------------------------------------------------------------
  //! Get uid
  //----------------------------------------------------------------------------
  virtual uid_t getCUid() const = 0;

  //----------------------------------------------------------------------------
  //! Set uid
  //----------------------------------------------------------------------------
  virtual void setCUid(uid_t uid) = 0;

  //----------------------------------------------------------------------------
  //! Get gid
  //----------------------------------------------------------------------------
  virtual gid_t getCGid() const = 0;

  //----------------------------------------------------------------------------
  //! Set gid
  //----------------------------------------------------------------------------
  virtual void setCGid(gid_t gid) = 0;

  //----------------------------------------------------------------------------
  //! Get layout
  //----------------------------------------------------------------------------
  virtual layoutId_t getLayoutId() const = 0;

  //----------------------------------------------------------------------------
  //! Set layout
  //----------------------------------------------------------------------------
  virtual void setLayoutId(layoutId_t layoutId) = 0;

  //----------------------------------------------------------------------------
  //! Get flags
  //----------------------------------------------------------------------------
  virtual uint16_t getFlags() const = 0;

  //----------------------------------------------------------------------------
  //! Get the n-th flag
  //----------------------------------------------------------------------------
  virtual bool getFlag(uint8_t n) = 0;

  //----------------------------------------------------------------------------
  //! Set flags
  //----------------------------------------------------------------------------
  virtual void setFlags(uint16_t flags) = 0;

  //----------------------------------------------------------------------------
  //! Set the n-th flag
  //----------------------------------------------------------------------------
  virtual void setFlag(uint8_t n, bool flag) = 0;

  //----------------------------------------------------------------------------
  //! Set the FileMDSvc object
  //----------------------------------------------------------------------------
  virtual void setFileMDSvc(IFileMDSvc* fileMDSvc) = 0;

  //----------------------------------------------------------------------------
  //! Get the FileMDSvc object
  //----------------------------------------------------------------------------
  virtual IFileMDSvc* getFileMDSvc() = 0;

  //----------------------------------------------------------------------------
  //! Get symbolic link
  //----------------------------------------------------------------------------
  virtual std::string getLink() const = 0;

  //----------------------------------------------------------------------------
  //! Set symbolic link
  //----------------------------------------------------------------------------
  virtual void setLink(std::string link) = 0;

  //----------------------------------------------------------------------------
  //! Check if symbolic link
  //----------------------------------------------------------------------------
  virtual bool isLink() const = 0;

  //----------------------------------------------------------------------------
  //! Add extended attribute
  //----------------------------------------------------------------------------
  virtual void setAttribute(const std::string& name,
                            const std::string& value) = 0;

  //----------------------------------------------------------------------------
  //! Remove attribute
  //----------------------------------------------------------------------------
  virtual void removeAttribute(const std::string& name) = 0;

  //----------------------------------------------------------------------------
  //! Remove all attributes
  //----------------------------------------------------------------------------
  virtual void clearAttributes() = 0;

  //----------------------------------------------------------------------------
  //! Check if the attribute exist
  //----------------------------------------------------------------------------
  virtual bool hasAttribute(const std::string& name) const = 0;

  //----------------------------------------------------------------------------
  //! Return number of attributes
  //----------------------------------------------------------------------------
  virtual size_t numAttributes() const = 0;

  //----------------------------------------------------------------------------
  //! Get the attribute
  //----------------------------------------------------------------------------
  virtual std::string getAttribute(const std::string& name) const = 0;

  //----------------------------------------------------------------------------
  //! Get map copy of the extended attributes
  //----------------------------------------------------------------------------
  virtual XAttrMap getAttributes() const = 0;

  //----------------------------------------------------------------------------
  //! Serialize the object to a buffer
  //----------------------------------------------------------------------------
  virtual void serialize(Buffer& buffer) = 0;

  //----------------------------------------------------------------------------
  //! Deserialize the class to a buffer
  //----------------------------------------------------------------------------
  virtual void deserialize(const Buffer& buffer) = 0;

  //----------------------------------------------------------------------------
  //! Get value tracking changes to the metadata object
  //----------------------------------------------------------------------------
  virtual uint64_t getClock() const
  {
    return 0;
  }

  //----------------------------------------------------------------------------
  //! Check if object is "deleted" - in the sense that it's not valid anymore
  //----------------------------------------------------------------------------
  virtual bool isDeleted() const
  {
    return mIsDeleted;
  }

  //----------------------------------------------------------------------------
  //! Set file as "deleted" - in the sense that it's not valid anymore
  //----------------------------------------------------------------------------
  virtual void setDeleted()
  {
    mIsDeleted = true;
  }

  //----------------------------------------------------------------------------
  //! Get locality hint for this file.
  //----------------------------------------------------------------------------
  virtual std::string getLocalityHint() const
  {
    return LocalityHint::build(ContainerIdentifier(getContainerId()), getName());
  }

  //----------------------------------------------------------------------------
  //! Get env representation of the file object
  //!
  //! @param env string where representation is stored
  //! @param escapeAnd if true escape & with #AND# ...
  //----------------------------------------------------------------------------
  virtual void getEnv(std::string& env, bool escapeAnd = false) = 0;

  //----------------------------------------------------------------------------
  //! Delete copy constructor and assignment operator to avoid "slicing"
  //! when dealing with derived classes.
  //----------------------------------------------------------------------------
  IFileMD(const IFileMD& other) = delete;

  IFileMD& operator=(const IFileMD& other) = delete;

  template<typename ObjectMDPtr, typename LockType> friend class
    NSObjectMDBaseLock;
  template<typename ObjectMDPtr, typename LockType> friend class NSObjectMDLock;
  template<typename ObjectMDPtr, typename LockType> friend class
    NSObjectMDTryLock;
  friend class LockableNSObjMD;

protected:
  mutable std::shared_timed_mutex mMutex;

private:
  std::atomic<bool>
  mIsDeleted; ///< Mark if object is still in cache but it was deleted

  //----------------------------------------------------------------------------
  //! getMutex()
  //----------------------------------------------------------------------------
  std::shared_timed_mutex& getMutex() const override
  {
    return mMutex;
  }
};

EOSNSNAMESPACE_END

#endif // EOS_NS_IFILE_MD_HH
