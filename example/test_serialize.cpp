#include <iostream>
#include <cassert>

using namespace std;
#include <cmw/serialize/serializable.h>
#include <cmw/serialize/data_stream.h>
#include <vector>
using namespace hnu::cmw::serialize;

enum QosDurabilityPolicy {
  DURABILITY_SYSTEM_DEFAULT = 0,
  DURABILITY_TRANSIENT_LOCAL = 1,
  DURABILITY_VOLATILE = 2,
};


enum RoleType {
  ROLE_NODE = 1,
  ROLE_WRITER = 2,
  ROLE_READER = 3,
  ROLE_SERVER = 4,
  ROLE_CLIENT = 5,
  ROLE_PARTICIPANT = 6,
};

class Data_test : public Serializable
{
public:
    string a;
    uint32_t b;
    RoleType role;
    QosDurabilityPolicy policy = DURABILITY_SYSTEM_DEFAULT;
    std::vector<int> image;
    int c;
    void show(){
        std::cout << "a:" << a << " b:" << b << " role:" <<(int)role << " c:" << c <<std::endl;
    }
    SERIALIZE(a,b,role,c,policy,image)
};


class Data_pb : public Serializable
{
public:
    string c;
    Data_test b;
    void show(){
        std::cout << "c:" << c <<std::endl;
    }
    SERIALIZE(c,b)
};
struct PowerData_test : public Serializable
{
    float fx;//x轴力
    float fy;//y轴力
    float fz;//z轴力
    float Mx;//x轴力矩
    float My;//y轴力矩
    float Mz;//z轴力矩
    RoleType role;
    QosDurabilityPolicy policy = DURABILITY_SYSTEM_DEFAULT;
    void show(){
        std::cout << "fx:" << fx << " fy:" << fy << " fz " <<std::endl;
        std::cout<< " role:" <<(int)role << " Mx:" <<   Mx  << " My:" << My <<"MZ"<< Mz <<std::endl;
    }
    SERIALIZE(fx,fy,fz,role,Mx,My,Mz,policy)
};
struct PowerData_pb : public Serializable
{
    float fx;
    float fy;
    float fz;
    float Mx;
    float My;
    float Mz;
    RoleType role;
    QosDurabilityPolicy policy = DURABILITY_SYSTEM_DEFAULT;
    void show(){
        std::cout << "fx:" << fx << " fy:" << fy << " fz " <<std::endl;
        std::cout<< " role:" <<(int)role << " Mx:" <<   Mx  << " My:" << My <<"MZ"<< Mz <<std::endl;
    }
    SERIALIZE(fx,fy,fz,role,Mx,My,Mz,policy)
};
int main()
{

    DataStream ds;

    Data_test data;
    data.a = "test";
    data.role = ROLE_CLIENT;
    data.b = 5;
    data.c = 500;
    data.image = {1, 2, 3, 4};


    Data_pb data_test;
    data_test.b = data;
    data_test.c = "test";
    ds << data_test;

    Data_pb data1;

    ds >> data1;
    assert(data1.b.image == data.image);

    DataStream truncated("x", 1);
    char output[2] = {};
    assert(!truncated.read(output, sizeof(output)));

    data1.b.show();
    data1.show();
    return 0;
}
